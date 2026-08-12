package com.neuf.mssqllogsync.sink.doris;

import com.neuf.mssqllogsync.config.SyncConfig;
import com.neuf.mssqllogsync.event.ChangeEvent;
import com.neuf.mssqllogsync.event.OpType;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Best-effort Doris target schema alignment for latest-state warehouse sync.
 *
 * <p>This operator is intentionally advisory: DDL failures are logged and ignored
 * by default so source synchronization is not stopped by an incompatible/narrowing
 * target schema change. Normal Stream Load remains responsible for surfacing row
 * write failures when the target schema is still incompatible.
 */
public class DorisSchemaSyncOperator extends RichMapFunction<ChangeEvent, ChangeEvent> {
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(DorisSchemaSyncOperator.class);

    private final SyncConfig.DorisSinkConfig config;
    private transient Connection connection;
    private transient Set<String> knownColumns;
    private transient Counter addColumnSuccess;
    private transient Counter alterColumnSuccess;
    private transient Counter schemaSyncIgnoredFailures;

    public DorisSchemaSyncOperator(SyncConfig.DorisSinkConfig config) {
        this.config = config;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        SyncConfig.DorisSchemaSyncConfig sync = config.getSchemaSync();
        if (sync == null || !sync.isEnabled()) return;
        if (sync.getJdbcUrl() == null || sync.getJdbcUrl().isBlank()) {
            throw new IllegalArgumentException("sink.doris.schemaSync.jdbcUrl is required when schemaSync.enabled=true");
        }
        connection = DriverManager.getConnection(sync.getJdbcUrl(), config.getUsername(), config.getPassword());
        connection.setAutoCommit(true);
        knownColumns = new HashSet<>();

        MetricGroup g = getRuntimeContext().getMetricGroup()
                .addGroup("mssql").addGroup("sink").addGroup("doris").addGroup("schemaSync");
        addColumnSuccess = g.counter("addColumnSuccess");
        alterColumnSuccess = g.counter("alterColumnSuccess");
        schemaSyncIgnoredFailures = g.counter("ignoredFailures");
        LOG.info("Doris schema sync enabled via JDBC URL {}", redactJdbcUrl(sync.getJdbcUrl()));
    }

    @Override
    public ChangeEvent map(ChangeEvent event) {
        SyncConfig.DorisSchemaSyncConfig sync = config.getSchemaSync();
        if (event == null || sync == null || !sync.isEnabled()) return event;
        if (event.getOp() == OpType.DELETE || event.getAfter() == null || event.getAfter().isEmpty()) return event;

        TargetTable target = resolveTarget(event);
        for (Map.Entry<String, Object> entry : event.getAfter().entrySet()) {
            String column = entry.getKey();
            if (column == null || column.isBlank() || column.startsWith("__DORIS_")) continue;
            String key = target.database + "." + target.table + "." + column;
            if (knownColumns.contains(key) && !sync.isAlterExistingTypes()) continue;
            try {
                if (!columnExists(target, column)) {
                    executeDdl("ALTER TABLE " + q(target.database) + "." + q(target.table)
                            + " ADD COLUMN " + q(column) + " " + inferDorisType(entry.getValue()) + " NULL");
                    knownColumns.add(key);
                    if (addColumnSuccess != null) addColumnSuccess.inc();
                    LOG.warn("Doris schema sync added column {}.{}.{}", target.database, target.table, column);
                } else {
                    knownColumns.add(key);
                    if (sync.isAlterExistingTypes()) {
                        executeDdl("ALTER TABLE " + q(target.database) + "." + q(target.table)
                                + " MODIFY COLUMN " + q(column) + " " + inferDorisType(entry.getValue()) + " NULL");
                        if (alterColumnSuccess != null) alterColumnSuccess.inc();
                        LOG.warn("Doris schema sync modified column {}.{}.{} to inferred type {}",
                                target.database, target.table, column, inferDorisType(entry.getValue()));
                    }
                }
            } catch (Exception ex) {
                if (schemaSyncIgnoredFailures != null) schemaSyncIgnoredFailures.inc();
                String message = "Doris schema sync ignored failure for " + target.database + "." + target.table
                        + "." + column + ": " + ex.getMessage();
                if (sync.isIgnoreFailures()) {
                    LOG.warn(message);
                } else {
                    throw new IllegalStateException(message, ex);
                }
            }
        }
        return event;
    }

    private boolean columnExists(TargetTable target, String column) throws SQLException {
        String sql = "SELECT 1 FROM information_schema.columns WHERE table_schema=? AND table_name=? AND column_name=? LIMIT 1";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, target.database);
            ps.setString(2, target.table);
            ps.setString(3, column);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private void executeDdl(String sql) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.execute();
        }
    }

    private TargetTable resolveTarget(ChangeEvent event) {
        SyncConfig.DorisSchemaSyncConfig sync = config.getSchemaSync();
        String configuredDb = sync == null ? null : sync.getDatabase();
        if (configuredDb != null && !configuredDb.isBlank()) {
            return new TargetTable(configuredDb, event.getTable());
        }
        String id = config.getTableIdentifier();
        if (id != null && id.contains(".")) {
            String[] parts = id.split("\\.", 2);
            return new TargetTable(parts[0], parts[1]);
        }
        return new TargetTable(id, event.getTable());
    }

    static String inferDorisType(Object value) {
        if (value == null) return "STRING";
        if (value instanceof Boolean) return "BOOLEAN";
        if (value instanceof Byte || value instanceof Short || value instanceof Integer) return "INT";
        if (value instanceof Long) return "BIGINT";
        if (value instanceof Float || value instanceof Double) return "DOUBLE";
        if (value instanceof BigDecimal) {
            BigDecimal bd = (BigDecimal) value;
            int scale = Math.max(0, bd.scale());
            int precision = Math.max(bd.precision(), scale + 1);
            if (precision > 38) return "STRING";
            return "DECIMAL(" + precision + "," + scale + ")";
        }
        if (value instanceof java.sql.Date || value instanceof LocalDate) return "DATE";
        if (value instanceof java.sql.Timestamp || value instanceof java.util.Date
                || value instanceof LocalDateTime || value instanceof OffsetDateTime) return "DATETIME(6)";
        return "STRING";
    }

    private static String q(String identifier) {
        if (identifier == null || identifier.isBlank()) {
            throw new IllegalArgumentException("Blank Doris identifier");
        }
        return "`" + identifier.replace("`", "``") + "`";
    }

    private static String redactJdbcUrl(String url) {
        if (url == null) return "";
        int q = url.indexOf('?');
        return q >= 0 ? url.substring(0, q) + "?[REDACTED]" : url;
    }

    @Override
    public void close() throws Exception {
        if (connection != null) {
            connection.close();
            connection = null;
        }
        super.close();
    }

    private static final class TargetTable {
        final String database;
        final String table;

        TargetTable(String database, String table) {
            this.database = database;
            this.table = table;
        }
    }
}
