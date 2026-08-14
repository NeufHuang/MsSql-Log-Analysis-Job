package com.neuf.mssqllogsync.config;

import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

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
        /** Connection-level retry policy for transient JDBC failures. */
        private RetryConfig retry = new RetryConfig();
        /** In-memory transaction buffer guards (see {@link TransactionBufferConfig}). */
        private TransactionBufferConfig transactionBuffer = new TransactionBufferConfig();
        /** Full-table snapshot phase config (see {@link SnapshotConfig}). */
        private SnapshotConfig snapshot = new SnapshotConfig();
        /**
         * true (default): acquire a SQL Server application lock (sp_getapplock) at
         * startup and fail fast if another job already holds it. Prevents two Flink
         * job instances from polling the same fn_dblog and corrupting each other's
         * LSN checkpoint (duplicate/lost events). Disable only for single-instance
         * testing where no HA is needed.
         */
        private boolean singleInstance = true;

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

        public RetryConfig getRetry() { return retry; }
        public void setRetry(RetryConfig retry) { this.retry = retry; }

        public TransactionBufferConfig getTransactionBuffer() { return transactionBuffer; }
        public void setTransactionBuffer(TransactionBufferConfig transactionBuffer) { this.transactionBuffer = transactionBuffer; }

        public boolean isSingleInstance() { return singleInstance; }
        public void setSingleInstance(boolean singleInstance) { this.singleInstance = singleInstance; }
        public SnapshotConfig getSnapshot() { return snapshot; }
        public void setSnapshot(SnapshotConfig snapshot) { this.snapshot = snapshot; }
        /**
         * Behaviour when a TRUNCATE TABLE transaction commits on the source. TRUNCATE
         * does not produce per-row DELETE records in fn_dblog (extent deallocation),
         * so the downstream table would silently keep rows the source removed.
         * "fail" (default): fail fast with a descriptive error so an operator can
         * reconcile the target (re-truncate / re-run full snapshot). "skip": log +
         * count and keep going — the operator explicitly accepts the divergence.
         */
        private String onTruncate = "fail";

        public String getOnTruncate() { return onTruncate; }
        public void setOnTruncate(String onTruncate) { this.onTruncate = onTruncate; }
    }

    /**
     * Guards for the in-memory transaction buffer in {@code FnDblogSource}. The
     * source must buffer row events until the matching commit record is observed
     * (committed-only filtering). These limits protect the TaskManager from
     * unbounded buffering when a single transaction touches a very large number
     * of rows (bulk UPDATE/DELETE) or many transactions stay open concurrently.
     *
     * <p>When a limit is exceeded the job fails fast with a descriptive error
     * instead of silently emitting potentially uncommitted data. The task will
     * then restart per {@code flink.restartStrategy} and replay the same log
     * batch, so with an unlimited restart strategy this becomes a hard stop:
     * raise the limits for your workload or review the offending transaction.
     */
    public static class TransactionBufferConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        /** Max concurrent open transactions buffered before failing fast. */
        private int maxActiveTransactions = 1000;
        /** Max buffered row events per single transaction before failing fast. */
        private int maxEventsPerTransaction = 10000;

        public int getMaxActiveTransactions() { return maxActiveTransactions; }
        public void setMaxActiveTransactions(int maxActiveTransactions) { this.maxActiveTransactions = maxActiveTransactions; }
        public int getMaxEventsPerTransaction() { return maxEventsPerTransaction; }
        public void setMaxEventsPerTransaction(int maxEventsPerTransaction) { this.maxEventsPerTransaction = maxEventsPerTransaction; }
    }

    /** Full-table snapshot ("bootstrap") phase run before the log phase. Reads every
     * configured table in primary-key order and emits the current row set as INSERT
     * events, so a downstream warehouse/report store can be initialised from the
     * existing data — something the log phase alone cannot provide.
     *
     * <p>Correctness model:
     * <ul>
     *   <li>The LSN visible on the server before the first batch is captured as the
     *       <b>anchor</b> and persisted in checkpoint state together with the shard
     *       cursor. Restarts keep using the same anchor.</li>
     *   <li>After every table has been scanned, the log phase starts at the anchor,
     *       replaying all changes that happened during the snapshot. Duplicates are
     *       harmless because downstream sinks upsert by primary key.</li>
     *   <li>Tables without a primary key are rejected at startup (fail-fast): their
     *       snapshot rows could not be safely replayed or upserted.</li>
     * </ul>
     *
     * <p>Resource note: a full scan of a large table is a heavy read on the secondary.
     * Schedule the initial run in a low-traffic window and use {@code pauseMs} to
     * throttle between batches.
     */
    public static class SnapshotConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        /** Enable the snapshot phase. Default false = behave exactly like before. */
        private boolean enabled = false;
        /** Rows fetched per batch (SELECT TOP n). */
        private int batchSize = 10000;
        /** Pause between batches, ms. 0 = no pause (fastest, heaviest on source). */
        private long pauseMs = 0L;

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public int getBatchSize() { return batchSize; }
        public void setBatchSize(int batchSize) { this.batchSize = batchSize; }
        public long getPauseMs() { return pauseMs; }
        public void setPauseMs(long pauseMs) { this.pauseMs = pauseMs; }
    }


    /**
     * Per-call backoff for transient JDBC failures (network blip, login timeout,
     * SQL Server failover). Sits BELOW Flink's restart strategy: if all attempts
     * here fail the exception is rethrown and the Flink task restarts.
     */
    public static class RetryConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        private int maxAttempts = 5;
        private long initialDelayMs = 1_000L;
        private long maxDelayMs = 30_000L;
        private double backoffMultiplier = 2.0;
        /** ±jitter as a fraction of the computed delay (0.0–1.0). */
        private double jitterRatio = 0.2;

        public int getMaxAttempts() { return maxAttempts; }
        public void setMaxAttempts(int maxAttempts) { this.maxAttempts = maxAttempts; }

        public long getInitialDelayMs() { return initialDelayMs; }
        public void setInitialDelayMs(long initialDelayMs) { this.initialDelayMs = initialDelayMs; }

        public long getMaxDelayMs() { return maxDelayMs; }
        public void setMaxDelayMs(long maxDelayMs) { this.maxDelayMs = maxDelayMs; }

        public double getBackoffMultiplier() { return backoffMultiplier; }
        public void setBackoffMultiplier(double backoffMultiplier) { this.backoffMultiplier = backoffMultiplier; }

        public double getJitterRatio() { return jitterRatio; }
        public void setJitterRatio(double jitterRatio) { this.jitterRatio = jitterRatio; }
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
         * "changed-only" (default) or "full-image". "full-image" routes partial
         * UPDATEs through {@code EnrichOperator} lazy-fetch to produce full
         * before/after row images (v3, implemented).
         */
        private String mode = "changed-only";
        /**
         * EnrichOperator lazy-fetch failure policy when update.mode=full-image.
         * "fail" (default): the task fails fast and Flink restarts per its restart
         * strategy — the offending row keeps failing until fixed or skipped.
         * "skip": log + count the failure and drop this UPDATE, relying on a later
         * INSERT/DELETE to represent the final dataset state. No dead-letter yet.
         */
        private String onFetchError = "fail";
        /**
         * When update.mode=changed-only but a table has variable-length columns
         * (nvarchar/varchar/decimal/...), the raw UPDATE slice cannot be fully decoded
         * into per-column before/after pairs (the variable-area offset table is outside
         * the slice). Setting this true (default) routes such UPDATEs through
         * {@code EnrichOperator} lazy-fetch anyway, so variable-length column values
         * are not silently lost. Set false to keep pure changed-only decoding (those
         * columns appear as partials / are dropped).
         */
        private boolean autoEnrichVarColumns = true;

        public String getMode() { return mode; }
        public void setMode(String mode) { this.mode = mode; }
        public String getOnFetchError() { return onFetchError; }
        public void setOnFetchError(String onFetchError) { this.onFetchError = onFetchError; }
        public boolean isAutoEnrichVarColumns() { return autoEnrichVarColumns; }
        public void setAutoEnrichVarColumns(boolean autoEnrichVarColumns) { this.autoEnrichVarColumns = autoEnrichVarColumns; }
    }

    // ----------------------------------------------------------------------
    // sink
    // ----------------------------------------------------------------------
    public static class SinkConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        /** Sink type identifier; "console" (default), "kafka", or "doris". */
        private String type = "console";
        private ConsoleSinkConfig console = new ConsoleSinkConfig();
        private KafkaSinkConfig kafka = new KafkaSinkConfig();
        private DorisSinkConfig doris = new DorisSinkConfig();

        public String getType() { return type; }
        public void setType(String type) { this.type = type; }

        public ConsoleSinkConfig getConsole() { return console; }
        public void setConsole(ConsoleSinkConfig console) { this.console = console; }

        public KafkaSinkConfig getKafka() { return kafka; }
        public void setKafka(KafkaSinkConfig kafka) { this.kafka = kafka; }

        public DorisSinkConfig getDoris() { return doris; }
        public void setDoris(DorisSinkConfig doris) { this.doris = doris; }
    }

    public static class ConsoleSinkConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        /** When true, emit pretty-printed JSON; otherwise single-line. */
        private boolean pretty = false;

        public boolean isPretty() { return pretty; }
        public void setPretty(boolean pretty) { this.pretty = pretty; }
    }

    /**
     * Kafka sink configuration. Wired via Flink 1.18 KafkaSink (DataStream.sinkTo).
     * Defaults assume a single-broker localhost setup; production should override
     * {@code bootstrapServers}, {@code routing}, and {@code delivery} explicitly.
     */
    public static class KafkaSinkConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        private String bootstrapServers = "localhost:9092";
        /** Wire format. Today: "debezium-json" (only). */
        private String format = "debezium-json";
        private KafkaRoutingConfig routing = new KafkaRoutingConfig();
        private KafkaDeliveryConfig delivery = new KafkaDeliveryConfig();
        private KafkaKeyConfig key = new KafkaKeyConfig();
        /** Optional Debezium connector identity surfaced inside source.* envelope. */
        private String connectorName = "mssql-log-sync";
        private String connectorVersion = "1.0.0";
        /** Reported under source.db; null = leave field null. */
        private String databaseName;
        /** Extra raw producer properties (e.g. acks, compression.type, linger.ms). */
        private Map<String, String> producerProps = new LinkedHashMap<>();

        public String getBootstrapServers() { return bootstrapServers; }
        public void setBootstrapServers(String bootstrapServers) { this.bootstrapServers = bootstrapServers; }

        public String getFormat() { return format; }
        public void setFormat(String format) { this.format = format; }

        public KafkaRoutingConfig getRouting() { return routing; }
        public void setRouting(KafkaRoutingConfig routing) { this.routing = routing; }

        public KafkaDeliveryConfig getDelivery() { return delivery; }
        public void setDelivery(KafkaDeliveryConfig delivery) { this.delivery = delivery; }

        public KafkaKeyConfig getKey() { return key; }
        public void setKey(KafkaKeyConfig key) { this.key = key; }

        public String getConnectorName() { return connectorName; }
        public void setConnectorName(String connectorName) { this.connectorName = connectorName; }

        public String getConnectorVersion() { return connectorVersion; }
        public void setConnectorVersion(String connectorVersion) { this.connectorVersion = connectorVersion; }

        public String getDatabaseName() { return databaseName; }
        public void setDatabaseName(String databaseName) { this.databaseName = databaseName; }

        public Map<String, String> getProducerProps() { return producerProps; }
        public void setProducerProps(Map<String, String> producerProps) { this.producerProps = producerProps; }
    }

    public static class KafkaRoutingConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        /** "single" or "per-table". */
        private String mode = "per-table";
        /** Used when mode="single": the literal topic name. */
        private String topic = "mssql.cdc";
        /** Used when mode="per-table": topic = "{topicPrefix}.{schema}.{table}". */
        private String topicPrefix = "mssql";

        public String getMode() { return mode; }
        public void setMode(String mode) { this.mode = mode; }
        public String getTopic() { return topic; }
        public void setTopic(String topic) { this.topic = topic; }
        public String getTopicPrefix() { return topicPrefix; }
        public void setTopicPrefix(String topicPrefix) { this.topicPrefix = topicPrefix; }
    }

    public static class KafkaDeliveryConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        /** "at-least-once" (idempotent producer) or "exactly-once" (Flink 2PC + Kafka tx). */
        private String semantic = "at-least-once";
        /** Required when semantic="exactly-once". Per Flink doc must be unique per job. */
        private String transactionalIdPrefix = "mssql-log-sync";
        /** Producer transaction.timeout.ms; ignored unless exactly-once. */
        private long transactionTimeoutMs = 900_000L;

        public String getSemantic() { return semantic; }
        public void setSemantic(String semantic) { this.semantic = semantic; }
        public String getTransactionalIdPrefix() { return transactionalIdPrefix; }
        public void setTransactionalIdPrefix(String transactionalIdPrefix) { this.transactionalIdPrefix = transactionalIdPrefix; }
        public long getTransactionTimeoutMs() { return transactionTimeoutMs; }
        public void setTransactionTimeoutMs(long transactionTimeoutMs) { this.transactionTimeoutMs = transactionTimeoutMs; }
    }

    public static class KafkaKeyConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        /** "pk" (default), "table", or "none". */
        private String strategy = "pk";

        public String getStrategy() { return strategy; }
        public void setStrategy(String strategy) { this.strategy = strategy; }
    }

    /**
     * Doris sink configuration. Uses flink-doris-connector's Stream Load with
     * JsonDebeziumSchemaSerializer to consume our Debezium JSON envelope natively.
     * Doris target table MUST be Unique Key model for CDC upsert/delete semantics.
     */
    public static class DorisSinkConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        /** Doris FE http address(es), comma-separated. e.g. "fe1:8030,fe2:8030". */
        private String fenodes = "127.0.0.1:8030";
        /** Target table identifier: "database.table". For multi-table mode, set the database name only. */
        private String tableIdentifier = "";
        /**
         * false (default): ALL source tables are written to the single table in
         * {@code tableIdentifier}. The job fails fast at startup if more than one
         * source table is configured, because silently merging tables corrupts data.
         * true: route each event to {@code {targetDatabase}.{event.table}}; the
         * target database comes from {@code schemaSync.database} or the database
         * part of {@code tableIdentifier}. Requires a Unique Key model per table.
         */
        private boolean multiTable = false;
        private String username = "root";
        private String password = "";
        /**
         * Label prefix for Stream Load. Must be globally unique per job to ensure
         * exactly-once semantics with 2PC. Default derives from connector identity.
         */
        private String labelPrefix = "mssql-log-sync";
        /** Whether to enable two-phase commit for exactly-once. Default true. */
        private boolean enable2pc = true;
        /** Whether to enable delete via __DORIS_DELETE_SIGN__. Requires Unique Key model. */
        private boolean enableDelete = true;
        /** Optional Debezium connector identity surfaced inside source.* envelope (matches Kafka sink). */
        private String connectorName = "mssql-log-sync";
        private String connectorVersion = "1.0.0";
        /** Reported under source.db; null = leave field null. */
        private String databaseName;
        /** Extra Stream Load properties (e.g. read_json_by_line, format). */
        private Map<String, String> streamLoadProps = new LinkedHashMap<>();
        /** Optional best-effort Doris schema sync over JDBC/MySQL protocol. */
        private DorisSchemaSyncConfig schemaSync = new DorisSchemaSyncConfig();

        public String getFenodes() { return fenodes; }
        public void setFenodes(String fenodes) { this.fenodes = fenodes; }

        public String getTableIdentifier() { return tableIdentifier; }
        public void setTableIdentifier(String tableIdentifier) { this.tableIdentifier = tableIdentifier; }

        public boolean isMultiTable() { return multiTable; }
        public void setMultiTable(boolean multiTable) { this.multiTable = multiTable; }

        public String getUsername() { return username; }
        public void setUsername(String username) { this.username = username; }

        public String getPassword() { return password; }
        public void setPassword(String password) { this.password = password; }

        public String getLabelPrefix() { return labelPrefix; }
        public void setLabelPrefix(String labelPrefix) { this.labelPrefix = labelPrefix; }

        public boolean isEnable2pc() { return enable2pc; }
        public void setEnable2pc(boolean enable2pc) { this.enable2pc = enable2pc; }

        public boolean isEnableDelete() { return enableDelete; }
        public void setEnableDelete(boolean enableDelete) { this.enableDelete = enableDelete; }

        public String getConnectorName() { return connectorName; }
        public void setConnectorName(String connectorName) { this.connectorName = connectorName; }

        public String getConnectorVersion() { return connectorVersion; }
        public void setConnectorVersion(String connectorVersion) { this.connectorVersion = connectorVersion; }

        public String getDatabaseName() { return databaseName; }
        public void setDatabaseName(String databaseName) { this.databaseName = databaseName; }

        public Map<String, String> getStreamLoadProps() { return streamLoadProps; }
        public void setStreamLoadProps(Map<String, String> streamLoadProps) { this.streamLoadProps = streamLoadProps; }

        public DorisSchemaSyncConfig getSchemaSync() { return schemaSync; }
        public void setSchemaSync(DorisSchemaSyncConfig schemaSync) { this.schemaSync = schemaSync; }
    }

    public static class DorisSchemaSyncConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        private boolean enabled = false;
        /** Doris JDBC/MySQL protocol URL, e.g. jdbc:mysql://fe-host:9030/db. */
        private String jdbcUrl;
        /** Optional database override; empty = parse from tableIdentifier. */
        private String database;
        private boolean ignoreFailures = true;
        /** Try ALTER TABLE MODIFY COLUMN for existing columns when inferred source type changes. */
        private boolean alterExistingTypes = false;

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public String getJdbcUrl() { return jdbcUrl; }
        public void setJdbcUrl(String jdbcUrl) { this.jdbcUrl = jdbcUrl; }
        public String getDatabase() { return database; }
        public void setDatabase(String database) { this.database = database; }
        public boolean isIgnoreFailures() { return ignoreFailures; }
        public void setIgnoreFailures(boolean ignoreFailures) { this.ignoreFailures = ignoreFailures; }
        public boolean isAlterExistingTypes() { return alterExistingTypes; }
        public void setAlterExistingTypes(boolean alterExistingTypes) { this.alterExistingTypes = alterExistingTypes; }
    }

    // ----------------------------------------------------------------------
    // flink
    // ----------------------------------------------------------------------
    public static class FlinkConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        private long checkpointIntervalMs = 10000L;
        private int parallelism = 1;

        /**
         * Parallelism of the EnrichOperator (lazy-fetch). Must be >= 1. Source stays at 1,
         * keyBy(schema.table) fans events out to this many tasks. Tune to (#tables, JDBC pool).
         */
        private int enrichParallelism = 1;
        /**
         * Parallelism of the sink stage. keyBy(schema.table) before the sink preserves per-table
         * ordering while allowing tables to be written in parallel.
         */
        private int sinkParallelism = 1;
        /**
         * keyBy routing granularity.
         * "table" (default): key = schema.table — per-table ordering, single-table events are
         *   serialized to one subtask (parallelism ceiling = number of tables).
         * "pk": key = schema.table + primary key — same-key events stay ordered, different-key
         *   rows of the same table parallelize across subtasks. Enables single large table
         *   throughput at the cost of no global per-table ordering (allowed by the warehouse
         *   latest-state contract: order per table+primary key only).
         */
        private String keyBy = "table";

        /**
         * Checkpoint tuning. EXACTLY_ONCE is recommended for state recovery semantics,
         * but our source is at-least-once by nature (poll-based, no transactional read).
         * Default keeps current behaviour. Allowed: "AT_LEAST_ONCE" | "EXACTLY_ONCE".
         */
        private String checkpointingMode = "AT_LEAST_ONCE";
        /** Hard ceiling on a single checkpoint duration. */
        private long checkpointTimeoutMs = 60_000L;
        /** Minimum pause between two checkpoints; prevents back-to-back attempts. */
        private long minPauseBetweenCheckpointsMs = 2_000L;
        /** How many checkpoints can be in flight at once. */
        private int maxConcurrentCheckpoints = 1;
        /** Consecutive failed checkpoints tolerated before failing the job. 0 = fail immediately. */
        private int tolerableCheckpointFailures = 3;

        /**
         * Persistent checkpoint storage. Empty = use Flink's default (jobmanager memory,
         * not persistent — fine for local dev, NOT safe for production restart).
         * Set to a directory URI like "file:///var/lib/mssql-log-sync/checkpoints"
         * or "hdfs://..." / "s3://..." for persistence across JM restarts.
         */
        private String checkpointStorageDir = "";
        /** Savepoint default directory; used by `flink savepoint` if not overridden on CLI. */
        private String savepointDir = "";

        /**
         * Restart strategy on operator/task failure (e.g. transient JDBC drop).
         * Allowed: "none" | "fixed-delay" | "exponential-delay".
         */
        private String restartStrategy = "fixed-delay";
        /** fixed-delay: attempts; exponential-delay: ignored. */
        private int restartAttempts = Integer.MAX_VALUE;
        /** fixed-delay: delay between attempts. */
        private long restartDelayMs = 5_000L;

        public long getCheckpointIntervalMs() { return checkpointIntervalMs; }
        public void setCheckpointIntervalMs(long checkpointIntervalMs) { this.checkpointIntervalMs = checkpointIntervalMs; }

        public int getParallelism() { return parallelism; }
        public void setParallelism(int parallelism) { this.parallelism = parallelism; }

        public int getEnrichParallelism() { return enrichParallelism; }
        public void setEnrichParallelism(int enrichParallelism) { this.enrichParallelism = enrichParallelism; }

        public int getSinkParallelism() { return sinkParallelism; }
        public void setSinkParallelism(int sinkParallelism) { this.sinkParallelism = sinkParallelism; }

        public String getKeyBy() { return keyBy; }
        public void setKeyBy(String keyBy) { this.keyBy = keyBy; }

        public String getCheckpointingMode() { return checkpointingMode; }
        public void setCheckpointingMode(String checkpointingMode) { this.checkpointingMode = checkpointingMode; }

        public long getCheckpointTimeoutMs() { return checkpointTimeoutMs; }
        public void setCheckpointTimeoutMs(long checkpointTimeoutMs) { this.checkpointTimeoutMs = checkpointTimeoutMs; }

        public long getMinPauseBetweenCheckpointsMs() { return minPauseBetweenCheckpointsMs; }
        public void setMinPauseBetweenCheckpointsMs(long minPauseBetweenCheckpointsMs) { this.minPauseBetweenCheckpointsMs = minPauseBetweenCheckpointsMs; }

        public int getMaxConcurrentCheckpoints() { return maxConcurrentCheckpoints; }
        public void setMaxConcurrentCheckpoints(int maxConcurrentCheckpoints) { this.maxConcurrentCheckpoints = maxConcurrentCheckpoints; }

        public int getTolerableCheckpointFailures() { return tolerableCheckpointFailures; }
        public void setTolerableCheckpointFailures(int tolerableCheckpointFailures) { this.tolerableCheckpointFailures = tolerableCheckpointFailures; }

        public String getCheckpointStorageDir() { return checkpointStorageDir; }
        public void setCheckpointStorageDir(String checkpointStorageDir) { this.checkpointStorageDir = checkpointStorageDir; }

        public String getSavepointDir() { return savepointDir; }
        public void setSavepointDir(String savepointDir) { this.savepointDir = savepointDir; }

        public String getRestartStrategy() { return restartStrategy; }
        public void setRestartStrategy(String restartStrategy) { this.restartStrategy = restartStrategy; }

        public int getRestartAttempts() { return restartAttempts; }
        public void setRestartAttempts(int restartAttempts) { this.restartAttempts = restartAttempts; }

        public long getRestartDelayMs() { return restartDelayMs; }
        public void setRestartDelayMs(long restartDelayMs) { this.restartDelayMs = restartDelayMs; }
    }
}
