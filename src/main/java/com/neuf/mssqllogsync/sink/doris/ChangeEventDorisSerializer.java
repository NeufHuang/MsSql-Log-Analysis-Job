package com.neuf.mssqllogsync.sink.doris;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.neuf.mssqllogsync.config.SyncConfig;
import com.neuf.mssqllogsync.event.ChangeEvent;
import com.neuf.mssqllogsync.event.OpType;
import org.apache.doris.flink.cfg.DorisOptions;
import org.apache.doris.flink.sink.writer.serializer.DorisRecord;
import org.apache.doris.flink.sink.writer.serializer.DorisRecordSerializer;
import org.apache.doris.flink.sink.util.DeleteOperation;

import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A {@link DorisRecordSerializer} that derives delete/upsert routing directly
 * from the {@link ChangeEvent} object, bypassing any Debezium JSON envelope
 * re-parsing. This eliminates the double-serialization contract risk where
 * JsonDebeziumSchemaSerializer re-parses a JSON string to determine the
 * {@code op} field — if the envelope format drifts, deletes silently become
 * upserts.
 *
 * <p>Serialization strategy:
 * <ul>
 *   <li>INSERT / UPDATE → serializes {@code after} row data as-is</li>
 *   <li>DELETE → serializes {@code before} row data with
 *       {@code __DORIS_DELETE_SIGN__ = 1} appended</li>
 * </ul>
 *
 * <p>Fallback: if the expected row map ({@code after} for insert/update,
 * {@code before} for delete) is null, the full event is serialized as a
 * best-effort row with the delete sign appropriately set.
 */
public final class ChangeEventDorisSerializer
        implements DorisRecordSerializer<ChangeEvent>, Serializable {

    private static final long serialVersionUID = 1L;

    private final DorisOptions dorisOptions;
    private final SyncConfig.DorisSinkConfig cfg;
    private final ObjectMapper objectMapper;

    public ChangeEventDorisSerializer(SyncConfig.DorisSinkConfig cfg, DorisOptions dorisOptions) {
        this.cfg = cfg;
        this.dorisOptions = dorisOptions;
        this.objectMapper = new ObjectMapper();
    }

    @Override
    public DorisRecord serialize(ChangeEvent event) {
        try {
            OpType op = event.getOp();
            String tableId = resolveTableId(event);

            if (op == OpType.DELETE) {
                return serializeDelete(event, tableId);
            } else {
                // INSERT or UPDATE → upsert
                return serializeUpsert(event, tableId);
            }
        } catch (Exception e) {
            throw new RuntimeException(
                    "Failed to serialize ChangeEvent to Doris record", e);
        }
    }

    /**
     * Resolve the target Doris table identifier for this event.
     * <ul>
     *   <li>Single-table mode: always {@code dorisOptions.getTableIdentifier()}.</li>
     *   <li>Multi-table mode: {@code {targetDatabase}.{event.table}} where the
     *       target database comes from {@code schemaSync.database} or the database
     *       part of {@code tableIdentifier}.</li>
     * </ul>
     */
    private String resolveTableId(ChangeEvent event) {
        if (!cfg.isMultiTable()) {
            return dorisOptions.getTableIdentifier();
        }
        String db = targetDatabase();
        return db + "." + event.getTable();
    }

    /** Database for multi-table routing; must be resolvable (validated at startup). */
    String targetDatabase() {
        SyncConfig.DorisSchemaSyncConfig sync = cfg.getSchemaSync();
        if (sync != null && sync.getDatabase() != null && !sync.getDatabase().isBlank()) {
            return sync.getDatabase();
        }
        String id = cfg.getTableIdentifier();
        if (id != null && id.contains(".")) {
            return id.split("\\.", 2)[0];
        }
        throw new IllegalStateException("sink.doris.multiTable=true requires a target database: "
                + "set sink.doris.schemaSync.database or a database.table sink.doris.tableIdentifier");
    }

    private DorisRecord serializeUpsert(ChangeEvent event, String tableId)
            throws Exception {
        Map<String, Object> row = pickRowData(event);
        byte[] bytes = objectMapper.writeValueAsBytes(row);
        return DorisRecord.of(tableId, bytes);
    }

    private DorisRecord serializeDelete(ChangeEvent event, String tableId)
            throws Exception {
        Map<String, Object> row = pickRowData(event);
        if (row == null) {
            row = new LinkedHashMap<>();
        }
        DeleteOperation.addDeleteSign(row, cfg.isEnableDelete());
        byte[] bytes = objectMapper.writeValueAsBytes(row);
        return DorisRecord.of(tableId, bytes);
    }

    /**
     * Picks the appropriate row data from the event:
     * <ul>
     *   <li>DELETE → {@code before} (falls back to {@code after}, then PK-only map)</li>
     *   <li>INSERT → {@code after} (falls back to PK-only map)</li>
     *   <li>UPDATE → {@code after} (falls back to {@code before}, then changedColumns,
     *       then PK-only map)</li>
     * </ul>
     *
     * <p>Whenever the picked map lacks known primary-key columns they are merged in
     * first: a Doris upsert without the key columns would write an unreferencable row.
     * The returned map is always a private copy — callers append the delete sign
     * without mutating the event's own row maps.
     */
    private static Map<String, Object> pickRowData(ChangeEvent event) {
        Map<String, Object> row;
        if (event.getOp() == OpType.DELETE) {
            row = firstNonNull(event.getBefore(), event.getAfter());
        } else {
            row = firstNonNull(event.getAfter(), event.getBefore());
            if (row == null && event.getChangedColumns() != null && !event.getChangedColumns().isEmpty()) {
                // Changed-only UPDATE: emit the new values of the changed columns.
                Map<String, Object> a = new LinkedHashMap<>();
                event.getChangedColumns().forEach((k, v) -> a.put(k, v.getAfter()));
                row = a;
            }
        }
        if (row == null) row = new LinkedHashMap<>();
        else row = new LinkedHashMap<>(row);
        Map<String, Object> pk = event.getPrimaryKey();
        if (pk != null) {
            for (Map.Entry<String, Object> e : pk.entrySet()) {
                row.putIfAbsent(e.getKey(), e.getValue());
            }
        }
        return row;
    }

    private static Map<String, Object> firstNonNull(Map<String, Object> a, Map<String, Object> b) {
        return a != null ? a : b;
    }
}
