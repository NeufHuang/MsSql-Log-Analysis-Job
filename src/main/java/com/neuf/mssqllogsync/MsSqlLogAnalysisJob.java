package com.neuf.mssqllogsync;

import com.neuf.mssqllogsync.config.ConfigLoader;
import com.neuf.mssqllogsync.config.SyncConfig;
import com.neuf.mssqllogsync.event.ChangeEvent;
import com.neuf.mssqllogsync.sink.ConsolePrintSink;
import com.neuf.mssqllogsync.sink.doris.DorisSinkBuilder;
import com.neuf.mssqllogsync.sink.kafka.KafkaSinkBuilder;
import com.neuf.mssqllogsync.source.EnrichOperator;
import com.neuf.mssqllogsync.source.FnDblogSource;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Flink job entry-point.
 *
 * <p>Usage:
 * <pre>
 *   flink run -c com.neuf.mssqllogsync.MsSqlLogAnalysisJob \
 *       mssql-log-analysis-job-1.0.0-SNAPSHOT.jar \
 *       [path/to/application.yaml] [savepoint-or-checkpoint-path]
 * </pre>
 *
 * <p>The optional second argument lets a MiniCluster run (i.e. {@code java -jar}) bootstrap
 * from a retained checkpoint or savepoint URI. Production Flink clusters should use
 * {@code flink run -s &lt;path&gt;} instead.
 */
public class MsSqlLogAnalysisJob {

    private static final Logger LOG = LoggerFactory.getLogger(MsSqlLogAnalysisJob.class);

    public static void main(String[] args) throws Exception {
        String configPath = (args != null && args.length > 0) ? args[0] : null;
        String resumePath = (args != null && args.length > 1) ? args[1] : null;
        SyncConfig config = ConfigLoader.load(configPath);

        Configuration flinkCfg = new Configuration();
        // parent-first is needed for `mvn exec:java` / MiniCluster (application classes on system classloader).
        // Under real `flink run`, child-first is the correct default. Gate via system property.
        if (Boolean.getBoolean("mssql.log.sync.parentFirst")) {
            flinkCfg.setString("classloader.resolve-order", "parent-first");
        }
        // MiniCluster direct-run (java -jar) builds its own Configuration and ignores
        // flink-conf/config.yaml, so the Web UI port can only be pinned here.
        // `flink run` on a real cluster reads the cluster config instead.
        String webPort = System.getProperty("web.port");
        if (notBlank(webPort)) {
            flinkCfg.setString("web.port", webPort.trim());
            LOG.info("Web UI port pinned via -Dweb.port: {}", webPort.trim());
        }
        // Pass savepoint default dir via Flink config so `flink savepoint <jobId>`
        // (without a target arg) lands in the configured location.
        SyncConfig.FlinkConfig fc = config.getFlink();
        if (notBlank(fc.getSavepointDir())) {
            flinkCfg.setString("state.savepoints.dir", fc.getSavepointDir());
        }
        if (notBlank(resumePath)) {
            flinkCfg.setString("execution.savepoint.path", resumePath);
            // Be lenient: if operator UID set has changed, don't fail the job.
            flinkCfg.setBoolean("execution.savepoint.ignore-unclaimed-state", true);
            LOG.info("Resuming from savepoint/checkpoint: {}", resumePath);
        }

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(flinkCfg);
        env.setParallelism(fc.getParallelism());

        configureCheckpointing(env, fc);
        configureRestart(env, fc);

        DataStream<ChangeEvent> source = env
                .addSource(new FnDblogSource(config))
                .setParallelism(1)
                .name("MSSQL-fn_dblog-Source")
                .uid("mssql-fn-dblog-source");

        boolean pkKeyBy = "pk".equalsIgnoreCase(fc.getKeyBy());
        int enrichParallelism = Math.max(1, fc.getEnrichParallelism());
        DataStream<ChangeEvent> enriched = source
                .keyBy(pkKeyBy ? MsSqlLogAnalysisJob::pkKey : MsSqlLogAnalysisJob::tableKey)
                .flatMap(new EnrichOperator(config))
                .setParallelism(enrichParallelism)
                .name("Enrich-LazyFetch")
                .uid("enrich-lazy-fetch");

        int sinkParallelism = Math.max(1, fc.getSinkParallelism());
        KeyedStream<ChangeEvent, String> keyedForSink =
                enriched.keyBy(pkKeyBy ? MsSqlLogAnalysisJob::pkKey : MsSqlLogAnalysisJob::tableKey);
        attachSink(keyedForSink, config.getSink(), config.getSource().getTables(), sinkParallelism);

        LOG.info("Submitting Flink job: MSSQL Log Analysis v3 (sink={} enrichParallelism={} sinkParallelism={} keyBy={})",
                config.getSink().getType(), enrichParallelism, sinkParallelism, fc.getKeyBy());
        env.execute("mssql-log-analysis-job-v3");
    }

    /** Routing key for keyBy: "schema.table". Keeps per-table ordering across fan-out. */
    private static String tableKey(ChangeEvent e) {
        return e.getSchema() + "." + e.getTable();
    }

    /**
     * Routing key for keyBy: "schema.table#pk1=v1|pk2=v2". Same primary key of a table
     * always maps to the same subtask (ordering preserved per table+primary key, as the
     * warehouse latest-state contract requires); different keys of the same table may
     * parallelize across subtasks — enabling single-large-table throughput. Events without
     * a primary key (raw partial UPDATE) fall back to the table-level key.
     */
    static String pkKey(ChangeEvent e) {
        String t = e.getSchema() + "." + e.getTable();
        Map<String, Object> pk = e.getPrimaryKey();
        if (pk == null || pk.isEmpty()) return t;
        StringBuilder sb = new StringBuilder(t).append('#');
        pk.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(en -> sb.append(en.getKey()).append('=').append(en.getValue()).append('|'));
        return sb.toString();
    }

    /**
     * Wire up checkpointing knobs (interval, mode, timeout, tolerance, persistent storage).
     * State of FnDblogSource (lastLsn) survives task restarts in all cases; survives JM
     * restart only when checkpointStorageDir is set.
     */
    private static void configureCheckpointing(StreamExecutionEnvironment env, SyncConfig.FlinkConfig fc) {
        CheckpointingMode mode = "EXACTLY_ONCE".equalsIgnoreCase(fc.getCheckpointingMode())
                ? CheckpointingMode.EXACTLY_ONCE
                : CheckpointingMode.AT_LEAST_ONCE;
        env.enableCheckpointing(fc.getCheckpointIntervalMs(), mode);

        CheckpointConfig cp = env.getCheckpointConfig();
        cp.setCheckpointTimeout(fc.getCheckpointTimeoutMs());
        cp.setMinPauseBetweenCheckpoints(fc.getMinPauseBetweenCheckpointsMs());
        cp.setMaxConcurrentCheckpoints(fc.getMaxConcurrentCheckpoints());
        cp.setTolerableCheckpointFailureNumber(fc.getTolerableCheckpointFailures());
        // Keep checkpoints on cancellation so an operator can restart from them.
        cp.setExternalizedCheckpointCleanup(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        if (notBlank(fc.getCheckpointStorageDir())) {
            cp.setCheckpointStorage(new FileSystemCheckpointStorage(fc.getCheckpointStorageDir()));
            LOG.info("Checkpoint storage: {} (persistent)", fc.getCheckpointStorageDir());
        } else {
            LOG.warn("Checkpoint storage NOT configured (flink.checkpointStorageDir empty). "
                    + "State will be lost on JobManager restart. Set a file:// or hdfs:// URI for production.");
        }

        LOG.info("Checkpointing: interval={}ms mode={} timeout={}ms minPause={}ms maxConcurrent={} tolerableFailures={}",
                fc.getCheckpointIntervalMs(), mode, fc.getCheckpointTimeoutMs(),
                fc.getMinPauseBetweenCheckpointsMs(), fc.getMaxConcurrentCheckpoints(),
                fc.getTolerableCheckpointFailures());
    }

    /** Auto-recover from transient task failures (e.g. JDBC timeout, network blip). */
    private static void configureRestart(StreamExecutionEnvironment env, SyncConfig.FlinkConfig fc) {
        String strategy = fc.getRestartStrategy() == null ? "" : fc.getRestartStrategy().toLowerCase();
        switch (strategy) {
            case "none":
                env.setRestartStrategy(RestartStrategies.noRestart());
                LOG.info("Restart strategy: none");
                break;
            case "exponential-delay":
                env.setRestartStrategy(RestartStrategies.exponentialDelayRestart(
                        Time.milliseconds(fc.getRestartDelayMs()),
                        Time.minutes(5),
                        2.0,
                        Time.hours(1),
                        0.1));
                LOG.info("Restart strategy: exponential-delay initial={}ms", fc.getRestartDelayMs());
                break;
            case "fixed-delay":
            default:
                env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                        fc.getRestartAttempts(),
                        Time.of(fc.getRestartDelayMs(), TimeUnit.MILLISECONDS)));
                LOG.info("Restart strategy: fixed-delay attempts={} delay={}ms",
                        fc.getRestartAttempts(), fc.getRestartDelayMs());
                break;
        }
    }

    private static boolean notBlank(String s) {
        return s != null && !s.trim().isEmpty();
    }

    /**
     * A single-table Doris sink silently merges every source table into one
     * target — corrupt data for multi-table sync. Fail fast unless multi-table
     * routing is explicitly enabled.
     */
    private static void validateDorisTableCount(List<String> sourceTables,
                                                SyncConfig.DorisSinkConfig doris) {
        if (doris.isMultiTable()) return;
        int tableCount = sourceTables == null ? 0 : sourceTables.size();
        if (tableCount > 1) {
            throw new IllegalStateException(
                    "sink.doris is configured with " + tableCount + " source table(s) but "
                            + "sink.doris.multiTable=false: all tables would be written into the single "
                            + "target " + doris.getTableIdentifier() + ". Either set sink.doris.multiTable=true "
                            + "(routes each event to {targetDatabase}.{table}) or restrict source.tables to one "
                            + "table for single-table Doris sync.");
        }
    }

    /**
     * Attach the configured sink to the keyed stream. Console sinks use the legacy
     * {@code addSink} (RichSinkFunction) API; Kafka uses the Flink 1.18 unified
     * {@link KafkaSink} via {@code sinkTo}.
     */
    private static void attachSink(KeyedStream<ChangeEvent, String> stream,
                                   SyncConfig.SinkConfig sinkCfg,
                                   List<String> sourceTables,
                                   int sinkParallelism) {
        String type = sinkCfg.getType() == null ? "console" : sinkCfg.getType().toLowerCase();
        switch (type) {
            case "kafka":
                KafkaSink<ChangeEvent> kafka = KafkaSinkBuilder.build(sinkCfg.getKafka());
                stream.sinkTo(kafka)
                        .setParallelism(sinkParallelism)
                        .name("Kafka-Sink")
                        .uid("kafka-sink");
                LOG.info("Sink wired: kafka (bootstrap={}, format={}, routing.mode={}, delivery={})",
                        sinkCfg.getKafka().getBootstrapServers(),
                        sinkCfg.getKafka().getFormat(),
                        sinkCfg.getKafka().getRouting() != null
                                ? sinkCfg.getKafka().getRouting().getMode() : "per-table",
                        sinkCfg.getKafka().getDelivery() != null
                                ? sinkCfg.getKafka().getDelivery().getSemantic() : "at-least-once");
                return;
            case "doris":
                validateDorisTableCount(sourceTables, sinkCfg.getDoris());
                DorisSinkBuilder.attach(stream, sinkCfg.getDoris(), sinkParallelism);
                LOG.info("Sink wired: doris (fenodes={}, table={}, enable2pc={}, enableDelete={})",
                        sinkCfg.getDoris().getFenodes(),
                        sinkCfg.getDoris().getTableIdentifier(),
                        sinkCfg.getDoris().isEnable2pc(),
                        sinkCfg.getDoris().isEnableDelete());
                return;
            case "console":
                stream.addSink(new ConsolePrintSink(sinkCfg.getConsole()))
                        .setParallelism(sinkParallelism)
                        .name("Console-Print-Sink")
                        .uid("console-print-sink");
                LOG.info("Sink wired: console (pretty={})", sinkCfg.getConsole().isPretty());
                return;
            default:
                LOG.warn("Sink type '{}' is not implemented yet; falling back to console.", type);
                stream.addSink(new ConsolePrintSink(sinkCfg.getConsole()))
                        .setParallelism(sinkParallelism)
                        .name("Console-Print-Sink")
                        .uid("console-print-sink");
        }
    }
}
