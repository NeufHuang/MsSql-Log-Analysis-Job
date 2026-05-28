package com.neuf.mssqllogsync.config;

import java.io.Serializable;
import java.util.List;

/**
 * Job-wide configuration loaded from application.yaml.
 *
 * <p>v2.2 layout:
 * <pre>
 *   source: {type, jdbcUrl, username, password, pollIntervalMs, batchSize,
 *            startLsn, tables, output:{delete:{mode}, update:{mode}}}
 *   sink:   {type, console:{pretty}}
 *   flink:  {checkpointIntervalMs, parallelism}
 * </pre>
 */
public class SyncConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private SourceConfig source = new SourceConfig();
    private SinkConfig sink = new SinkConfig();
    private FlinkConfig flink = new FlinkConfig();

    public SourceConfig getSource() { return source; }
    public void setSource(SourceConfig source) { this.source = source; }

    public SinkConfig getSink() { return sink; }
    public void setSink(SinkConfig sink) { this.sink = sink; }

    public FlinkConfig getFlink() { return flink; }
    public void setFlink(FlinkConfig flink) { this.flink = flink; }

    // ----------------------------------------------------------------------
    // source
    // ----------------------------------------------------------------------
    public static class SourceConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        /** Source type identifier; only "mssql-fn-dblog" is implemented today. */
        private String type = "mssql-fn-dblog";
        private String jdbcUrl;
        private String username;
        private String password;
        private long pollIntervalMs = 2000L;
        private int batchSize = 1000;
        /** Optional explicit start LSN. null/empty = current min LSN. */
        private String startLsn;
        /** Whitelist of tables, "schema.table". */
        private List<String> tables;
        /** Per-event-type output behaviour. */
        private OutputConfig output = new OutputConfig();

        public String getType() { return type; }
        public void setType(String type) { this.type = type; }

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

        public OutputConfig getOutput() { return output; }
        public void setOutput(OutputConfig output) { this.output = output; }
    }

    public static class OutputConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        private DeleteOutputConfig delete = new DeleteOutputConfig();
        private UpdateOutputConfig update = new UpdateOutputConfig();

        public DeleteOutputConfig getDelete() { return delete; }
        public void setDelete(DeleteOutputConfig delete) { this.delete = delete; }

        public UpdateOutputConfig getUpdate() { return update; }
        public void setUpdate(UpdateOutputConfig update) { this.update = update; }
    }

    public static class DeleteOutputConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        /** "pk-only" (default, before contains PK columns only) or "full-row". */
        private String mode = "pk-only";

        public String getMode() { return mode; }
        public void setMode(String mode) { this.mode = mode; }
    }

    public static class UpdateOutputConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        /**
         * "changed-only" (default, current v2.1 semantics) or "full-image".
         * "full-image" requires source-side enrich which is on the v3 roadmap;
         * setting it today logs a warning and falls back to "changed-only".
         */
        private String mode = "changed-only";

        public String getMode() { return mode; }
        public void setMode(String mode) { this.mode = mode; }
    }

    // ----------------------------------------------------------------------
    // sink
    // ----------------------------------------------------------------------
    public static class SinkConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        /** Sink type identifier; only "console" is implemented today. */
        private String type = "console";
        private ConsoleSinkConfig console = new ConsoleSinkConfig();

        public String getType() { return type; }
        public void setType(String type) { this.type = type; }

        public ConsoleSinkConfig getConsole() { return console; }
        public void setConsole(ConsoleSinkConfig console) { this.console = console; }
    }

    public static class ConsoleSinkConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        /** When true, emit pretty-printed JSON; otherwise single-line. */
        private boolean pretty = false;

        public boolean isPretty() { return pretty; }
        public void setPretty(boolean pretty) { this.pretty = pretty; }
    }

    // ----------------------------------------------------------------------
    // flink
    // ----------------------------------------------------------------------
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
