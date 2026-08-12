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
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * JDBC-based {@link RowFetcher} that queries the source database to fetch current row images.
 *
 * <p>Caches a {@link PreparedStatement} per table for repeated lookups. The connection is
 * auto-managed: opened on first use, and recreated if found stale.
 *
 * <p>Query pattern per table:
 * <pre>
 *   SELECT col1, col2, ... FROM [schema].[table] WITH (NOLOCK) WHERE pk1 = ? [AND pk2 = ?]
 * </pre>
 *
 * <p>NOLOCK hint avoids taking shared locks on the data pages, minimising interference
 * with the workload (acceptable for CDC after-image since we tolerate eventual consistency).
 */
public class JdbcRowFetcher implements RowFetcher {

    private static final Logger LOG = LoggerFactory.getLogger(JdbcRowFetcher.class);

    private final SyncConfig.SourceConfig config;
    private final BackoffPolicy backoff;
    private java.util.function.IntConsumer retryCounter;
    private Connection connection;
    private final Map<String, PreparedStatement> statementCache = new HashMap<>();

    public JdbcRowFetcher(SyncConfig.SourceConfig config) {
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
    public Map<String, Object> fetchRow(TableMeta meta, Object[] pkValues) throws Exception {
        if (pkValues == null || pkValues.length == 0) return null;
        return backoff.execute("rowFetch " + meta.fullName(),
                () -> doFetchRow(meta, pkValues),
                this::resetConnection,
                retryCounter);
    }

    private Map<String, Object> doFetchRow(TableMeta meta, Object[] pkValues) throws SQLException {
        ensureConnection();
        PreparedStatement ps = getOrCreateStatement(meta);
        bindPkParams(ps, meta, pkValues);

        try (ResultSet rs = ps.executeQuery()) {
            if (!rs.next()) return null; // row deleted between log event and fetch

            List<ColumnMeta> cols = meta.getColumnsPhysical();
            Map<String, Object> row = new LinkedHashMap<>(cols.size());
            for (int i = 0; i < cols.size(); i++) {
                ColumnMeta col = cols.get(i);
                Object val = rs.getObject(i + 1);
                // Normalize JDBC values into the same wire shape as the direct log
                // decoder (TypeCodec): binary -> 0x..., time -> ISO string, unsupported
                // -> <skip:...>. Keeps enrich/UPDATE output consistent with direct
                // INSERT/DELETE so consumers see one format per column.
                row.put(col.getName(), JdbcValueNormalizer.normalize(col, val));
            }
            return row;
        }
    }

    /** Drop the cached connection and prepared statements so the next call rebuilds them. */
    private void resetConnection() {
        for (PreparedStatement ps : statementCache.values()) {
            try { ps.close(); } catch (SQLException ignored) {}
        }
        statementCache.clear();
        if (connection != null) {
            try { connection.close(); } catch (SQLException ignored) {}
            connection = null;
        }
        LOG.info("RowFetcher connection state reset; will reopen on next attempt");
    }

    @Override
    public void close() {
        for (PreparedStatement ps : statementCache.values()) {
            try { ps.close(); } catch (SQLException ignored) {}
        }
        statementCache.clear();
        if (connection != null) {
            try { connection.close(); } catch (SQLException ignored) {}
            connection = null;
        }
    }

    // =========================================================================
    // Internal
    // =========================================================================

    private void ensureConnection() throws SQLException {
        if (connection == null || connection.isClosed()) {
            // Clear stale cached statements
            statementCache.clear();
            connection = DriverManager.getConnection(
                    config.getJdbcUrl(), config.getUsername(), config.getPassword());
            connection.setReadOnly(true);
            connection.setAutoCommit(true);
            LOG.info("Opened JDBC connection for RowFetcher");
        }
    }

    public void invalidateTable(String fullName) {
        PreparedStatement ps = statementCache.remove(fullName);
        if (ps != null) {
            try { ps.close(); } catch (SQLException ignored) {}
        }
    }

    private PreparedStatement getOrCreateStatement(TableMeta meta) throws SQLException {
        String key = meta.fullName();
        PreparedStatement ps = statementCache.get(key);
        if (ps != null && !ps.isClosed()) return ps;

        String sql = buildSelectSql(meta);
        ps = connection.prepareStatement(sql);
        statementCache.put(key, ps);
        LOG.debug("Cached fetch statement for {}: {}", key, sql);
        return ps;
    }

    /**
     * Builds: SELECT col1, col2, ... FROM [schema].[table] WITH (NOLOCK) WHERE pk1=? AND pk2=?
     */
    private static String buildSelectSql(TableMeta meta) {
        List<ColumnMeta> cols = meta.getColumnsPhysical();
        List<ColumnMeta> pkCols = meta.getPrimaryKeyColumns();

        StringBuilder sb = new StringBuilder("SELECT ");
        for (int i = 0; i < cols.size(); i++) {
            if (i > 0) sb.append(", ");
            sb.append('[').append(cols.get(i).getName()).append(']');
        }
        sb.append(" FROM [").append(meta.getSchemaName()).append("].[")
          .append(meta.getTableName()).append("] WITH (NOLOCK) WHERE ");

        for (int i = 0; i < pkCols.size(); i++) {
            if (i > 0) sb.append(" AND ");
            sb.append('[').append(pkCols.get(i).getName()).append("] = ?");
        }
        return sb.toString();
    }

    private static void bindPkParams(PreparedStatement ps, TableMeta meta, Object[] pkValues) throws SQLException {
        List<ColumnMeta> pkCols = meta.getPrimaryKeyColumns();
        if (pkValues.length != pkCols.size()) {
            LOG.warn("PK value count mismatch: got {} value(s), expected {} PK column(s) for table {}",
                     pkValues.length, pkCols.size(), meta.fullName());
            throw new IllegalArgumentException(
                "PK value count mismatch: " + pkValues.length + " values for " + pkCols.size() + " PK columns");
        }
        for (int i = 0; i < pkCols.size(); i++) {
            ps.setObject(i + 1, pkValues[i]);
        }
    }
}
