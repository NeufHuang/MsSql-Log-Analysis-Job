package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.config.SyncConfig;
import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * JDBC implementation of {@link SnapshotReader} for the snapshot (bootstrap) phase.
 *
 * <p>Scan strategy per table: primary-key ordered range sharding.
 * <pre>
 *   SELECT TOP (?) col1, col2, ... FROM [s].[t] WITH (NOLOCK)
 *   WHERE ([pk1],[pk2],...) > (?,?,...)   -- omitted for the very first batch
 *   ORDER BY [pk1],[pk2],...
 * </pre>
 * Each batch returns at most {@code batchSize} rows; the last row's PK becomes the
 * cursor for the next batch, so restart-after-failure re-reads at most one batch
 * (downstream upserts make that replay harmless).
 *
 * <p>Only primary-key tables are scanned; callers must validate (no-PK tables are
 * rejected by the snapshot phase with fail-fast semantics).
 *
 * <p>The reader keeps its own JDBC connection, separate from the fn_dblog polling
 * connection, and wraps every call in {@link BackoffPolicy} like the other readers.
 */
public class JdbcSnapshotReader implements SnapshotReader {

    private static final Logger LOG = LoggerFactory.getLogger(JdbcSnapshotReader.class);

    private final SyncConfig.SourceConfig config;
    private final BackoffPolicy backoff;
    private java.util.function.IntConsumer retryCounter;

    private Connection connection;
    private PreparedStatement statement;
    private String statementKey;   // "schema.table" the cached statement was built for
    private int lastBatchSize = -1;

    public JdbcSnapshotReader(SyncConfig.SourceConfig config) {
        this.config = config;
        SyncConfig.RetryConfig rc = config.getRetry();
        this.backoff = new BackoffPolicy(
                rc.getMaxAttempts(), rc.getInitialDelayMs(), rc.getMaxDelayMs(),
                rc.getBackoffMultiplier(), rc.getJitterRatio());
    }

    /** Allow the source to wire up a metric counter that ticks on every retry attempt. */
    public void setRetryCounter(java.util.function.IntConsumer retryCounter) {
        this.retryCounter = retryCounter;
    }

    @Override
    public List<Map<String, Object>> fetchBatch(TableMeta meta, List<String> lastPkWire) throws Exception {
        return backoff.execute("snapshot " + meta.fullName(),
                () -> doFetchBatch(meta, lastPkWire),
                this::resetConnection,
                retryCounter);
    }

    private List<Map<String, Object>> doFetchBatch(TableMeta meta, List<String> lastPkWire) throws SQLException {
        ensureOpen();
        boolean firstBatch = lastPkWire == null;
        PreparedStatement ps = getOrCreateStatement(meta, firstBatch);
        int idx = 1;
        ps.setInt(idx++, snapshotBatchSize());
        if (!firstBatch) {
            List<Object> jdbcValues = SnapshotPkBinder.toJdbcValues(meta, lastPkWire);
            SnapshotPkBinder.bind(ps, jdbcValues, idx);
        }
        List<Map<String, Object>> rows = new ArrayList<>();
        try (ResultSet rs = ps.executeQuery()) {
            List<ColumnMeta> cols = meta.getColumnsPhysical();
            while (rs.next()) {
                Map<String, Object> row = new LinkedHashMap<>(cols.size());
                for (int i = 0; i < cols.size(); i++) {
                    ColumnMeta col = cols.get(i);
                    row.put(col.getName(), JdbcValueNormalizer.normalize(col, rs.getObject(i + 1)));
                }
                rows.add(row);
            }
        }
        lastBatchSize = rows.size();
        if (LOG.isDebugEnabled()) {
            LOG.debug("Snapshot batch for {}: {} row(s), firstBatch={}",
                    meta.fullName(), rows.size(), firstBatch);
        }
        return rows;
    }

    /** Batch size from the snapshot config (falls back to source.batchSize when unset). */
    private int snapshotBatchSize() {
        SyncConfig.SnapshotConfig sc = config.getSnapshot();
        int size = sc == null ? 0 : sc.getBatchSize();
        if (size <= 0) size = config.getBatchSize();
        return Math.max(1, size);
    }

    /**
     * Builds the sharded select for a table.
     *
     * <pre>
     *   single-col PK : WHERE [pk] > ?
     *   composite PK  : WHERE ([pk1],[pk2]) > (?,?)
     * </pre>
     *
     * SQL Server row-value constructors (2008+) compare lexicographically in the
     * same way ORDER BY sorts, so the shard boundary is exactly "rows after the
     * last row of the previous batch".
     */
    static String buildSelectSql(TableMeta meta) {
        List<ColumnMeta> cols = meta.getColumnsPhysical();
        List<ColumnMeta> pkCols = meta.getPrimaryKeyColumns();
        if (pkCols.isEmpty()) {
            throw new IllegalArgumentException("Snapshot requires a primary key: " + meta.fullName());
        }
        StringBuilder sb = new StringBuilder("SELECT TOP (?) ");
        for (int i = 0; i < cols.size(); i++) {
            if (i > 0) sb.append(", ");
            sb.append('[').append(cols.get(i).getName()).append(']');
        }
        sb.append(" FROM [").append(meta.getSchemaName()).append("].[")
          .append(meta.getTableName()).append("] WITH (NOLOCK)");
        if (pkCols.size() == 1) {
            sb.append(" WHERE [").append(pkCols.get(0).getName()).append("] > ?");
        } else {
            sb.append(" WHERE (");
            for (int i = 0; i < pkCols.size(); i++) {
                if (i > 0) sb.append(',');
                sb.append('[').append(pkCols.get(i).getName()).append(']');
            }
            sb.append(") > (");
            for (int i = 0; i < pkCols.size(); i++) {
                if (i > 0) sb.append(',');
                sb.append('?');
            }
            sb.append(')');
        }
        sb.append(" ORDER BY ");
        for (int i = 0; i < pkCols.size(); i++) {
            if (i > 0) sb.append(", ");
            sb.append('[').append(pkCols.get(i).getName()).append(']');
        }
        sb.append(" ASC");
        return sb.toString();
    }

    /**
     * First batch of a table has no cursor, so the WHERE shard predicate is omitted
     * (the statement then has exactly one parameter: TOP). Subsequent batches keep
     * the WHERE clause and bind TOP + PK parameters.
     */
    static String buildSelectSql(TableMeta meta, boolean fromStart) {
        String sql = buildSelectSql(meta);
        if (!fromStart) return sql;
        int where = sql.indexOf(" WHERE ");
        int order = sql.indexOf(" ORDER BY ");
        if (where < 0) return sql;
        return sql.substring(0, where) + sql.substring(order);
    }

    private void ensureOpen() throws SQLException {
        if (connection == null || connection.isClosed()) {
            connection = DriverManager.getConnection(
                    config.getJdbcUrl(), config.getUsername(), config.getPassword());
            connection.setReadOnly(true);
            connection.setAutoCommit(true);
            LOG.info("Opened JDBC connection for snapshot scanning");
        }
    }

    private PreparedStatement getOrCreateStatement(TableMeta meta, boolean firstBatch) throws SQLException {
        String key = meta.fullName() + (firstBatch ? "#first" : "#next");
        if (statement != null && !statement.isClosed() && key.equals(statementKey)) {
            return statement;
        }
        if (statement != null) {
            try { statement.close(); } catch (SQLException ignored) {}
        }
        statement = connection.prepareStatement(buildSelectSql(meta, firstBatch));
        statementKey = key;
        return statement;
    }

    /** Drop the cached connection and statement so the next call rebuilds them fresh. */
    private void resetConnection() {
        if (statement != null) {
            try { statement.close(); } catch (SQLException ignored) {}
            statement = null;
            statementKey = null;
        }
        if (connection != null) {
            try { connection.close(); } catch (SQLException ignored) {}
            connection = null;
        }
        LOG.info("Snapshot reader connection state reset; will reopen on next attempt");
    }

    /** Size of the last returned batch (diagnostics/metrics); -1 when nothing fetched yet. */
    public int getLastBatchSize() {
        return lastBatchSize;
    }

    @Override
    public void close() {
        resetConnection();
    }
}
