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
 *       Known primary-key columns are merged into both maps so consumers can rebuild the
 *       upsert key from the envelope alone. When both are unavailable (raw partial UPDATE),
 *       an extra {@code raw} field is attached under {@code source.raw} for debugging.</li>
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
        if (isColumnLevelUpdate(event)) {
            Map<String, Object> b = new LinkedHashMap<>();
            mergeKnownKeysFirst(b, event);
            event.getChangedColumns().forEach((k, v) -> b.put(k, v.getBefore()));
            return b;
        }
        return null;
    }

    private Map<String, Object> buildAfter(ChangeEvent event) {
        if (event.getAfter() != null) return event.getAfter();
        if (isColumnLevelUpdate(event)) {
            Map<String, Object> a = new LinkedHashMap<>();
            mergeKnownKeysFirst(a, event);
            event.getChangedColumns().forEach((k, v) -> a.put(k, v.getAfter()));
            return a;
        }
        return null;
    }

    /** Column-level UPDATE: no full image, but decoded per-column changes exist. */
    private static boolean isColumnLevelUpdate(ChangeEvent event) {
        return event.getOp() == OpType.UPDATE && event.getAfter() == null && event.getBefore() == null
                && event.getChangedColumns() != null && !event.getChangedColumns().isEmpty();
    }

    /**
     * Put known primary-key values at the front of a synthesized changed-only row map.
     * Consumers that rebuild the upsert key from {@code after} (the Debezium convention)
     * must not have to parse the Kafka record key or a separate field just to know
     * WHICH row changed. Changed columns still overwrite these keys when the PK itself
     * was part of the decoded slice.
     */
    private static void mergeKnownKeysFirst(Map<String, Object> row, ChangeEvent event) {
        Map<String, Object> pk = event.getPrimaryKey();
        if (pk == null || pk.isEmpty()) return;
        for (Map.Entry<String, Object> e : pk.entrySet()) {
            if (!row.containsKey(e.getKey())) row.put(e.getKey(), e.getValue());
        }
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
