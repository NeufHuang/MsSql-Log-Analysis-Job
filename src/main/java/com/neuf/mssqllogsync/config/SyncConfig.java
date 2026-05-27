package com.neuf.mssqllogsync.config;

import java.io.Serializable;
import java.util.List;

/**
 * Job-wide configuration loaded from application.yaml.
 */
public class SyncConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private SourceConfig source = new SourceConfig();
    private FlinkConfig flink = new FlinkConfig();

    public SourceConfig getSource() { return source; }
    public void setSource(SourceConfig source) { this.source = source; }

    public FlinkConfig getFlink() { return flink; }
    public void setFlink(FlinkConfig flink) { this.flink = flink; }

    public static class SourceConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        private String jdbcUrl;
        private String username;
        private String password;
        private long pollIntervalMs = 2000L;
        private int batchSize = 1000;
        /** Optional explicit start LSN. null/empty = current min LSN. */
        private String startLsn;
        /** Whitelist of tables, "schema.table". */
        private List<String> tables;

        public String getJdbcUrl() { return jdbcUrl; }
        public void setJdbcUrl(String jdbcUrl) { this.jdbcUrl = jdbcUrl; }

        public String getUsername() { return username; }
        public void setUsername(String username) { this.username = username; }

        public String getPassword() { return password; }
        public void setPassword(String password) { this.password = password; }

        public long getPollIntervalMs() { return pollIntervalMs; }
        public void setPollIntervalMs(long pollIntervalMs) { this.pollIntervalMs = pollIntervalMs; }

        public int getBatchSize() { return batchSize; }
        public void setBatchSize(int batchSize) { this.batchSize = batchSize; }

        public String getStartLsn() { return startLsn; }
        public void setStartLsn(String startLsn) { this.startLsn = startLsn; }

        public List<String> getTables() { return tables; }
        public void setTables(List<String> tables) { this.tables = tables; }
    }

    public static class FlinkConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        private long checkpointIntervalMs = 10000L;
        private int parallelism = 1;

        public long getCheckpointIntervalMs() { return checkpointIntervalMs; }
        public void setCheckpointIntervalMs(long checkpointIntervalMs) { this.checkpointIntervalMs = checkpointIntervalMs; }

        public int getParallelism() { return parallelism; }
        public void setParallelism(int parallelism) { this.parallelism = parallelism; }
    }
}
