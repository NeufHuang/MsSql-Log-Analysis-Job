package com.neuf.mssqllogsync.source;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.neuf.mssqllogsync.meta.TableMeta;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Orchestrates the snapshot (bootstrap) phase: iterates every configured table in a
 * deterministic order (sorted by {@code schema.table}), shard by shard, tracking the
 * cursor as {@code (tableIndex, lastPkWire)} so a restart can resume without rescanning.
 *
 * <p>State layout (single JSON document, persisted atomically in one Flink ListState
 * entry so the anchor LSN and the cursor can never diverge across a checkpoint):
 * <pre>
 * {
 *   "phase":  "snapshot" | "done",
 *   "anchor": "00000026:00000420:0001",   // LSN captured before the first batch
 *   "tableIndex": 2,                      // -1 = none started
 *   "lastPk": ["42", "A-001"]             // cursor tokens; null = start of table
 * }
 * </pre>
 *
 * <p>Callers drive it with {@link #nextBatch()}: it returns the next batch of rows for
 * the current table (empty list = current table exhausted, advance and keep calling),
 * or {@code null} when every table has been scanned. After a batch is emitted the caller
 * calls {@link #advanceCursor(List)} with the wire PK values of the batch's last row —
 * checkpoint barriers between batches then persist a consistent cursor.
 */
public final class SnapshotPhase {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TypeReference<List<String>> STRING_LIST = new TypeReference<List<String>>() {};

    private final List<TableMeta> tables;
    private final long pauseMs;
    private final SnapshotReader reader;

    private boolean done;
    private String anchorLsn;
    private int tableIndex;
    private List<String> lastPkWire;

    /**
     * @param cache  resolved table metadata (will be sorted by full name)
     * @param reader batch scanner
     * @param pauseMs pause between batches (throttle for secondary CPU/IO), 0 = none
     */
    public SnapshotPhase(List<TableMeta> cache, SnapshotReader reader, long pauseMs) {
        this.tables = cache.stream()
                .sorted(Comparator.comparing(TableMeta::fullName))
                .collect(Collectors.toList());
        this.reader = reader;
        this.pauseMs = Math.max(0L, pauseMs);
        this.done = false;
        this.tableIndex = 0;
        this.lastPkWire = null;
    }

    /** Restore a persisted state document produced by {@link #toJson()}. */
    public static SnapshotPhase fromJson(List<TableMeta> cache, SnapshotReader reader,
                                         long pauseMs, String json) throws Exception {
        SnapshotPhase phase = new SnapshotPhase(cache, reader, pauseMs);
        if (json == null || json.isEmpty()) return phase;
        Map<String, Object> m = MAPPER.readValue(json, new TypeReference<Map<String, Object>>() {});
        phase.done = "done".equals(m.get("phase"));
        phase.anchorLsn = m.get("anchor") == null ? null : m.get("anchor").toString();
        Object ti = m.get("tableIndex");
        phase.tableIndex = ti == null ? 0 : ((Number) ti).intValue();
        Object pk = m.get("lastPk");
        phase.lastPkWire = pk == null ? null
                : MAPPER.convertValue(pk, STRING_LIST);
        return phase;
    }

    /** Serialize the current cursor + anchor as a JSON state document. */
    public String toJson() throws JsonProcessingException {
        return MAPPER.writeValueAsString(java.util.Map.of(
                "phase", done ? "done" : "snapshot",
                "anchor", anchorLsn == null ? "" : anchorLsn,
                "tableIndex", tableIndex,
                "lastPk", lastPkWire == null ? java.util.Collections.emptyList() : lastPkWire));
    }

    public boolean isDone() { return done; }

    public String getAnchorLsn() { return anchorLsn; }

    public void setAnchorLsn(String anchorLsn) { this.anchorLsn = anchorLsn; }

    public int getTableIndex() { return tableIndex; }

    public List<String> getLastPkWire() { return lastPkWire; }

    /** Ordered table list (sorted by full name) this phase iterates. */
    public List<TableMeta> tables() {
        return tables;
    }

    /** The table currently being scanned, or null when done. */
    public TableMeta currentTable() {
        if (done || tableIndex < 0 || tableIndex >= tables.size()) return null;
        return tables.get(tableIndex);
    }

    /**
     * Fetch the next batch of rows for the current table.
     *
     * @return batch rows; empty list = current table exhausted (caller should call
     *         {@link #advanceTable()} and retry); {@code null} = phase complete
     */
    public List<Map<String, Object>> nextBatch() throws Exception {
        if (done) return null;
        TableMeta meta = currentTable();
        if (meta == null) {
            done = true;
            return null;
        }
        return reader.fetchBatch(meta, lastPkWire);
    }

    /** Mark the current table fully scanned and move to the next one (or done). */
    public void advanceTable() {
        if (done) return;
        tableIndex++;
        lastPkWire = null;
        if (tableIndex >= tables.size()) {
            done = true;
            tableIndex = tables.size();
        }
    }

    /** Record the cursor after a batch was emitted: wire PK values of the last row. */
    public void advanceCursor(List<Map<String, Object>> batch) {
        if (batch == null || batch.isEmpty()) return;
        TableMeta meta = currentTable();
        if (meta == null) return;
        Map<String, Object> lastRow = batch.get(batch.size() - 1);
        List<String> tokens = new ArrayList<>(meta.getPrimaryKeyColumns().size());
        for (com.neuf.mssqllogsync.meta.ColumnMeta pkCol : meta.getPrimaryKeyColumns()) {
            Object wire = lastRow.get(pkCol.getName());
            tokens.add(SnapshotPkBinder.encode(wire));
        }
        this.lastPkWire = tokens;
    }

    /** Sleep between batches when pauseMs > 0 (interrupt resets the thread's flag). */
    public void pause() {
        if (pauseMs <= 0) return;
        try {
            Thread.sleep(pauseMs);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    public long getPauseMs() { return pauseMs; }
}
