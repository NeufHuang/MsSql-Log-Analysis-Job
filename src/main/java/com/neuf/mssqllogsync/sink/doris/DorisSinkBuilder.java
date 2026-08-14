package com.neuf.mssqllogsync.sink.doris;

import com.neuf.mssqllogsync.config.SyncConfig;
import com.neuf.mssqllogsync.event.ChangeEvent;
import com.neuf.mssqllogsync.sink.serializer.DebeziumJsonSerializer;
import org.apache.doris.flink.cfg.DorisExecutionOptions;
import org.apache.doris.flink.cfg.DorisOptions;
import org.apache.doris.flink.cfg.DorisReadOptions;
import org.apache.doris.flink.sink.DorisSink;
import org.apache.doris.flink.sink.writer.serializer.DorisRecordSerializer;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Properties;

/**
 * Build a Flink {@link DorisSink} for {@link ChangeEvent} from job configuration.
 *
 * <p>Integration path:
 * <ol>
 *   <li>Route {@link ChangeEvent} directly into {@link DorisSink} via
 *       {@link ChangeEventDorisSerializer}</li>
 *   <li>The serializer derives op/sign/delete routing from {@code ChangeEvent.getOp()}
 *       <b>before</b> serialization, eliminating the double-parsing contract risk.</li>
 *   <li>The connector handles CDC semantics: INSERT→upsert, UPDATE→upsert, DELETE→delete sign</li>
 * </ol>
 *
 * <p>Doris target table <b>MUST</b> use the Unique Key model for proper CDC upsert/delete behavior.
 *
 * <p>Sink-side metrics under {@code mssql.sink.doris}:
 * <ul>
 *   <li>{@code serializedRows} (Counter) — records successfully serialized to Doris</li>
 *   <li>{@code serializeErrors} (Counter) — records that failed serialization (rare)</li>
 * </ul>
 */
public final class DorisSinkBuilder {

    private static final Logger LOG = LoggerFactory.getLogger(DorisSinkBuilder.class);

    private DorisSinkBuilder() {}

    /**
     * Attach a Doris sink to the given stream. Internally:
     * <ol>
     *   <li>Counts events via {@link MetricsMapFunction}</li>
     *   <li>Sinks to Doris via Stream Load with {@link ChangeEventDorisSerializer}</li>
     * </ol>
     *
     * @param stream         source stream of ChangeEvents (typically keyed by table)
     * @param cfg            Doris sink configuration
     * @param sinkParallelism parallelism for both map and sink operators
     */
    public static void attach(DataStream<ChangeEvent> stream,
                              SyncConfig.DorisSinkConfig cfg,
                              int sinkParallelism) {
        validate(cfg);

        // Step 1: Optional best-effort target schema sync, then lightweight metrics wrapper.
        DataStream<ChangeEvent> preparedStream = stream;
        if (cfg.getSchemaSync() != null && cfg.getSchemaSync().isEnabled()) {
            preparedStream = preparedStream
                    .map(new DorisSchemaSyncOperator(cfg))
                    .setParallelism(sinkParallelism)
                    .name("Doris-Schema-Sync")
                    .uid("doris-schema-sync");
        }
        DataStream<ChangeEvent> meteredStream = preparedStream
                .map(new MetricsMapFunction(cfg))
                .setParallelism(sinkParallelism)
                .name("Doris-Sink-Metrics")
                .uid("doris-sink-metrics");

        // Step 2: Build DorisSink<ChangeEvent> with ChangeEventDorisSerializer
        DorisSink<ChangeEvent> dorisSink = buildSink(cfg);

        meteredStream.sinkTo(dorisSink)
                .setParallelism(sinkParallelism)
                .name("Doris-Stream-Load-Sink")
                .uid("doris-stream-load-sink");

        LOG.info("DorisSink attached: fenodes={} table={} enable2pc={} enableDelete={} labelPrefix={}",
                cfg.getFenodes(), cfg.getTableIdentifier(),
                cfg.isEnable2pc(), cfg.isEnableDelete(), cfg.getLabelPrefix());
    }

    private static DorisSink<ChangeEvent> buildSink(SyncConfig.DorisSinkConfig cfg) {
        DorisOptions.Builder dorisOptionsBuilder = DorisOptions.builder()
                .setFenodes(cfg.getFenodes())
                .setUsername(cfg.getUsername())
                .setPassword(cfg.getPassword());
        if (cfg.isMultiTable()) {
            // Multi-table mode: leave tableIdentifier empty so the connector
            // enables multi-table load; per-record routing happens in the
            // ChangeEventDorisSerializer via DorisRecord.of(db.table, bytes).
            LOG.info("Doris sink in multi-table mode: routing each event to {}.{{event.table}}",
                    targetDatabase(cfg));
        } else {
            dorisOptionsBuilder.setTableIdentifier(cfg.getTableIdentifier());
        }
        DorisOptions dorisOptions = dorisOptionsBuilder.build();

        Properties streamLoadProps = new Properties();
        // Mandatory for JSON format
        streamLoadProps.setProperty("format", "json");
        streamLoadProps.setProperty("read_json_by_line", "true");
        // User-supplied properties override defaults
        if (cfg.getStreamLoadProps() != null) {
            for (Map.Entry<String, String> e : cfg.getStreamLoadProps().entrySet()) {
                if (e.getKey() != null && e.getValue() != null) {
                    streamLoadProps.setProperty(e.getKey(), e.getValue());
                }
            }
        }

        // Single-pass build: choose 2PC vs non-2PC based on config
        DorisExecutionOptions.Builder execBuilder = DorisExecutionOptions.builder()
                .setLabelPrefix(cfg.getLabelPrefix())
                .setDeletable(cfg.isEnableDelete())
                .setStreamLoadProp(streamLoadProps);
        if (cfg.isEnable2pc()) {
            execBuilder.enable2PC();
        } else {
            execBuilder.disable2PC();
        }
        DorisExecutionOptions executionOptions = execBuilder.build();

        // Use our own serializer that derives routing from ChangeEvent directly
        // instead of JsonDebeziumSchemaSerializer which re-parses a JSON string.
        DorisRecordSerializer<ChangeEvent> serializer =
                new ChangeEventDorisSerializer(cfg, dorisOptions);

        return DorisSink.<ChangeEvent>builder()
                .setDorisReadOptions(DorisReadOptions.builder().build())
                .setDorisExecutionOptions(executionOptions)
                .setDorisOptions(dorisOptions)
                .setSerializer(serializer)
                .build();
    }

    /**
     * Database used for multi-table routing: {@code schemaSync.database} if set,
     * else the database part of {@code tableIdentifier}. Fails fast when neither
     * resolves, mirroring {@link ChangeEventDorisSerializer#targetDatabase()}.
     */
    private static String targetDatabase(SyncConfig.DorisSinkConfig cfg) {
        SyncConfig.DorisSchemaSyncConfig sync = cfg.getSchemaSync();
        if (sync != null && sync.getDatabase() != null && !sync.getDatabase().isBlank()) {
            return sync.getDatabase();
        }
        String id = cfg.getTableIdentifier();
        if (id != null && id.contains(".")) {
            return id.split("\\.", 2)[0];
        }
        throw new IllegalArgumentException("sink.doris.multiTable=true requires a target database: "
                + "set sink.doris.schemaSync.database or a database.table sink.doris.tableIdentifier");
    }

    private static void validate(SyncConfig.DorisSinkConfig cfg) {
        if (cfg == null) {
            throw new IllegalArgumentException("sink.doris config is required");
        }
        if (cfg.getFenodes() == null || cfg.getFenodes().isEmpty()) {
            throw new IllegalArgumentException("sink.doris.fenodes is required");
        }
        if (cfg.isMultiTable()) {
            // Multi-table mode needs a resolvable target database for routing.
            targetDatabase(cfg);
        } else if (cfg.getTableIdentifier() == null || cfg.getTableIdentifier().isEmpty()) {
            throw new IllegalArgumentException(
                    "sink.doris.tableIdentifier is required (format: database.table)");
        }
        // BUG 2: validate username, password, and labelPrefix — missing checks
        // cause remote NPE / runtime failures.
        if (cfg.getUsername() == null || cfg.getUsername().isEmpty()) {
            throw new IllegalArgumentException("sink.doris.username is required");
        }
        if (cfg.getPassword() == null || cfg.getPassword().isEmpty()) {
            throw new IllegalArgumentException("sink.doris.password is required");
        }
        if (cfg.getLabelPrefix() == null || cfg.getLabelPrefix().isEmpty()) {
            throw new IllegalArgumentException("sink.doris.labelPrefix is required");
        }
    }

    /**
     * Pass-through map function that performs a real (validation) serialization of
     * every event so {@code serializedRows}/{@code serializeErrors} mean what their
     * names promise. The produced bytes are discarded — the Doris sink re-serializes
     * downstream — but a serialization failure is now caught, counted, and raised
     * here instead of surfacing as an opaque writer-side exception. The double
     * serialization cost is accepted for metric correctness on small JSON rows.
     */
    static final class MetricsMapFunction extends RichMapFunction<ChangeEvent, ChangeEvent> {
        private static final long serialVersionUID = 1L;

        private final SyncConfig.DorisSinkConfig cfg;
        private transient ChangeEventDorisSerializer serializer;
        private transient Counter serializedRows;
        private transient Counter serializeErrors;

        MetricsMapFunction(SyncConfig.DorisSinkConfig cfg) {
            this.cfg = cfg;
        }

        @Override
        public void open(Configuration parameters) throws Exception {
            super.open(parameters);
            MetricGroup g = getRuntimeContext().getMetricGroup()
                    .addGroup("mssql").addGroup("sink").addGroup("doris");
            this.serializedRows = g.counter("serializedRows");
            this.serializeErrors = g.counter("serializeErrors");
            DorisOptions dorisOptions = DorisOptions.builder()
                    .setFenodes(cfg.getFenodes())
                    .setUsername(cfg.getUsername())
                    .setPassword(cfg.getPassword())
                    .build();
            this.serializer = new ChangeEventDorisSerializer(cfg, dorisOptions);
        }

        @Override
        public ChangeEvent map(ChangeEvent event) throws Exception {
            try {
                serializer.serialize(event); // validate; result discarded
                serializedRows.inc();
                return event;
            } catch (Exception ex) {
                serializeErrors.inc();
                throw ex;
            }
        }
    }

    /**
     * Serializes {@link ChangeEvent} to Debezium JSON String for downstream DorisSink.
     * Uses {@link DebeziumJsonSerializer} parameterized with connector identity from
     * config so that Doris consumers receive correct {@code source.db}/{@code source.connector}
     * metadata. Exposes {@code mssql.sink.doris.serializedRows} and
     * {@code mssql.sink.doris.serializeErrors} counters via Flink metrics.
     *
     * @deprecated Replaced by {@link ChangeEventDorisSerializer} which derives routing
     *             from {@link ChangeEvent#getOp()} directly rather than re-parsing JSON.
     *             This class is retained only for reference / rollback; new code should
     *             use {@link MetricsMapFunction} + {@link ChangeEventDorisSerializer}.
     */
    @Deprecated
    static final class DebeziumJsonMapFunction extends RichMapFunction<ChangeEvent, String> {
        private static final long serialVersionUID = 1L;

        private final String connectorName;
        private final String connectorVersion;
        private final String databaseName;
        private transient DebeziumJsonSerializer serializer;
        private transient Counter serializedRows;
        private transient Counter serializeErrors;

        DebeziumJsonMapFunction(String connectorName, String connectorVersion, String databaseName) {
            this.connectorName = connectorName;
            this.connectorVersion = connectorVersion;
            this.databaseName = databaseName;
        }

        @Override
        public void open(Configuration parameters) {
            this.serializer = new DebeziumJsonSerializer(connectorName, connectorVersion, databaseName);
            MetricGroup g = getRuntimeContext().getMetricGroup()
                    .addGroup("mssql").addGroup("sink").addGroup("doris");
            this.serializedRows = g.counter("serializedRows");
            this.serializeErrors = g.counter("serializeErrors");
        }

        @Override
        public String map(ChangeEvent event) throws Exception {
            try {
                String json = new String(serializer.serializeValue(event), StandardCharsets.UTF_8);
                serializedRows.inc();
                return json;
            } catch (Exception ex) {
                serializeErrors.inc();
                throw ex;
            }
        }
    }
}
