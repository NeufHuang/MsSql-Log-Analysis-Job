package com.neuf.mssqllogsync.sink.serializer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.neuf.mssqllogsync.event.ChangeEvent;
import com.neuf.mssqllogsync.event.OpType;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Encode a {@link ChangeEvent} as a Debezium-style envelope JSON message.
 *
 * <p>Debezium 2.x wire layout (subset we emit):
 * <pre>
 * {
 *   "before": {...} | null,
 *   "after":  {...} | null,
 *   "source": {
 *     "version":   "1.0.0",
 *     "connector": "mssql-log-sync",
 *     "name":      "&lt;configurable&gt;",
 *     "ts_ms":     1700000000000,
 *     "db":        "&lt;configurable, may be null&gt;",
 *     "schema":    "dbo",
 *     "table":     "SyncOrders",
 *     "lsn":       "00000028:000006c1:0002",
 *     "txId":      "0000:000004cd"
 *   },
 *   "op":     "c"|"u"|"d"|"r",
 *   "ts_ms":  1700000000000
 * }
 * </pre>
 *
 * <p>Notes:
 * <ul>
 *   <li>{@code op} mapping: INSERT&rarr;c, UPDATE&rarr;u, DELETE&rarr;d.</li>
 *   <li>For UPDATE events that could not be enriched into a full image (downgrade path),
 *       {@code before}/{@code after} are best-effort: {@code before} reflects decoded old
 *       column values when present, {@code after} reflects decoded new column values.
 *       When both are unavailable (raw partial UPDATE), an extra {@code raw} field is
 *       attached under {@code source.raw} for debugging.</li>
 *   <li>The Kafka record key is the JSON of the PK map; null when no PK is known.</li>
 * </ul>
 */
public class DebeziumJsonSerializer implements ChangeEventSerializer {

    private static final long serialVersionUID = 1L;
    public static final String FORMAT = "debezium-json";

    private final String connectorName;
    private final String connectorVersion;
    private final String databaseName;
    private transient ObjectMapper mapper;

    public DebeziumJsonSerializer() {
        this("mssql-log-sync", "1.0.0", null);
    }

    public DebeziumJsonSerializer(String connectorName, String connectorVersion, String databaseName) {
        this.connectorName = connectorName != null ? connectorName : "mssql-log-sync";
        this.connectorVersion = connectorVersion != null ? connectorVersion : "1.0.0";
        this.databaseName = databaseName;
    }

    @Override
    public String format() {
        return FORMAT;
    }

    @Override
    public byte[] serializeValue(ChangeEvent event) throws Exception {
        ObjectMapper m = mapper();
        Map<String, Object> envelope = new LinkedHashMap<>();
        envelope.put("before", buildBefore(event));
        envelope.put("after", buildAfter(event));
        envelope.put("source", buildSource(event));
        envelope.put("op", opCode(event.getOp()));
        envelope.put("ts_ms", event.getTs());
        return m.writeValueAsBytes(envelope);
    }

    @Override
    public byte[] serializeKey(ChangeEvent event) throws Exception {
        Map<String, Object> pk = event.getPrimaryKey();
        if (pk == null || pk.isEmpty()) return null;
        return mapper().writeValueAsBytes(pk);
    }

    private Map<String, Object> buildBefore(ChangeEvent event) {
        if (event.getBefore() != null) return event.getBefore();
        // For column-level UPDATE with decoded changes, synthesize a partial before-map.
        if (event.getOp() == OpType.UPDATE && event.getChangedColumns() != null
                && !event.getChangedColumns().isEmpty()) {
            Map<String, Object> b = new LinkedHashMap<>();
            event.getChangedColumns().forEach((k, v) -> b.put(k, v.getBefore()));
            return b;
        }
        return null;
    }

    private Map<String, Object> buildAfter(ChangeEvent event) {
        if (event.getAfter() != null) return event.getAfter();
        if (event.getOp() == OpType.UPDATE && event.getChangedColumns() != null
                && !event.getChangedColumns().isEmpty()) {
            Map<String, Object> a = new LinkedHashMap<>();
            event.getChangedColumns().forEach((k, v) -> a.put(k, v.getAfter()));
            return a;
        }
        return null;
    }

    private Map<String, Object> buildSource(ChangeEvent event) {
        Map<String, Object> src = new LinkedHashMap<>();
        src.put("version", connectorVersion);
        src.put("connector", connectorName);
        src.put("name", connectorName);
        src.put("ts_ms", event.getTs());
        src.put("db", databaseName);
        src.put("schema", event.getSchema());
        src.put("table", event.getTable());
        src.put("lsn", event.getLsn());
        src.put("snapshot", event.isSnapshot() ? "true" : "false");
        src.put("txId", event.getTranId());
        // For raw partial UPDATE (no decoded changes, no enriched image), surface raw payload
        // so downstream consumers can still observe the change.
        if (event.getOp() == OpType.UPDATE && event.getAfter() == null
                && (event.getChangedColumns() == null || event.getChangedColumns().isEmpty())
                && event.getRaw() != null) {
            src.put("raw", event.getRaw());
        }
        return src;
    }

    private static String opCode(OpType op) {
        if (op == null) return "r";
        switch (op) {
            case INSERT: return "c";
            case UPDATE: return "u";
            case DELETE: return "d";
            default: return "r";
        }
    }

    private ObjectMapper mapper() {
        if (mapper == null) {
            mapper = new ObjectMapper()
                    .registerModule(new JavaTimeModule())
                    .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        }
        return mapper;
    }

    /** Public helper for tests / callers that want raw String output. */
    public String serializeValueAsString(ChangeEvent event) throws Exception {
        return new String(serializeValue(event), StandardCharsets.UTF_8);
    }
}
