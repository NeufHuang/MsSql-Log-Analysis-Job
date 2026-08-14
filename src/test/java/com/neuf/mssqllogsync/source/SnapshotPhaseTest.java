package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * SnapshotPhase orchestrates table-by-table sharded scanning with a checkpoint-safe
 * cursor. This test drives it with a fake reader and verifies: deterministic table
 * order, cursor advancement, table rollover, completion, and JSON state round-trip.
 */
class SnapshotPhaseTest {

    private static ColumnMeta col(int id, String name, String typeName, boolean pk) {
        return new ColumnMeta(id, name, 0, typeName,
                8, 18, 0, false,
                true, 0, 8, -1, id - 1,
                true, null, pk);
    }

    private static TableMeta table(String schema, String name, ColumnMeta... cols) {
        return new TableMeta(1L, 1L, 1L, schema, name, Arrays.asList(cols));
    }

    /** Fake reader serving row batches in PK order, one batch per call. */
    private static final class FakeReader implements SnapshotReader {
        final Map<String, List<List<Map<String, Object>>>> data = new LinkedHashMap<>();
        final List<String> calls = new ArrayList<>();

        void put(String fullName, List<List<Map<String, Object>>> batches) {
            data.put(fullName, batches);
        }

        @Override
        public List<Map<String, Object>> fetchBatch(TableMeta meta, List<String> lastPkWire) {
            List<List<Map<String, Object>>> batches = data.get(meta.fullName());
            int idx = 0;
            if (lastPkWire != null) {
                // Find the batch whose last row PK matches the cursor; serve the next.
                for (int i = 0; i < batches.size(); i++) {
                    Map<String, Object> lastRow = batches.get(i).get(batches.get(i).size() - 1);
                    boolean match = true;
                    for (int k = 0; k < meta.getPrimaryKeyColumns().size(); k++) {
                        String colName = meta.getPrimaryKeyColumns().get(k).getName();
                        if (!lastPkWire.get(k).equals(lastRow.get(colName).toString())) {
                            match = false;
                            break;
                        }
                    }
                    if (match) {
                        idx = i + 1;
                        break;
                    }
                }
            }
            calls.add(meta.fullName() + ":" + (lastPkWire == null ? "null" : lastPkWire));
            if (idx >= batches.size()) return Collections.emptyList();
            return batches.get(idx);
        }

        @Override
        public void close() {}
    }

    private static Map<String, Object> row(int id) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("Id", id);
        m.put("Code", "C" + id);
        return m;
    }

    @Test
    void scansTablesInFullNameOrder() {
        TableMeta b = table("dbo", "B", col(1, "Id", "int", true), col(2, "Code", "nvarchar", false));
        TableMeta a = table("dbo", "A", col(1, "Id", "int", true), col(2, "Code", "nvarchar", false));
        FakeReader reader = new FakeReader();
        reader.put("dbo.A", Collections.singletonList(Collections.singletonList(row(1))));
        reader.put("dbo.B", Collections.singletonList(Collections.singletonList(row(1))));

        SnapshotPhase phase = new SnapshotPhase(Arrays.asList(b, a), reader, 0L);
        assertEquals(Arrays.asList(a, b), phase.tables());
        assertSame(a, phase.currentTable());
    }

    @Test
    void advancesCursorAndRollsOverTables() throws Exception {
        TableMeta t = table("dbo", "T", col(1, "Id", "int", true), col(2, "Code", "nvarchar", false));
        FakeReader reader = new FakeReader();
        reader.put("dbo.T", Arrays.asList(
                Arrays.asList(row(1), row(2)),
                Collections.singletonList(row(3))));

        SnapshotPhase phase = new SnapshotPhase(Collections.singletonList(t), reader, 0L);
        // Batch 1
        List<Map<String, Object>> batch1 = phase.nextBatch();
        assertEquals(2, batch1.size());
        phase.advanceCursor(batch1);
        assertEquals(Collections.singletonList("2"), phase.getLastPkWire());
        assertEquals(Collections.singletonList("2"), phase.getLastPkWire());
        // Batch 2 (last)
        List<Map<String, Object>> batch2 = phase.nextBatch();
        phase.advanceCursor(batch2);
        assertEquals(Collections.singletonList("3"), phase.getLastPkWire());
        // Exhausted -> empty, then rollover -> done
        assertTrue(phase.nextBatch().isEmpty());
        assertFalse(phase.isDone());
        phase.advanceTable();
        assertTrue(phase.isDone());
        assertNull(phase.nextBatch());
    }

    @Test
    void jsonRoundTripRestoresCursorAndAnchor() throws Exception {
        TableMeta t = table("dbo", "T", col(1, "Id", "int", true), col(2, "Code", "nvarchar", false));
        FakeReader reader = new FakeReader();
        reader.put("dbo.T", Arrays.asList(
                Arrays.asList(row(1), row(2)),
                Collections.singletonList(row(3))));

        SnapshotPhase phase = new SnapshotPhase(Collections.singletonList(t), reader, 0L);
        phase.setAnchorLsn("00000026:00000420:0001");
        phase.nextBatch();
        phase.advanceCursor(Arrays.asList(row(1), row(2)));

        String json = phase.toJson();
        SnapshotPhase restored = SnapshotPhase.fromJson(
                Collections.singletonList(t), reader, 0L, json);
        assertFalse(restored.isDone());
        assertEquals("00000026:00000420:0001", restored.getAnchorLsn());
        assertEquals(Collections.singletonList("2"), restored.getLastPkWire());
        // Resumed scan continues with the next batch
        List<Map<String, Object>> resumed = restored.nextBatch();
        assertEquals(1, resumed.size());
        assertEquals(3, resumed.get(0).get("Id"));
    }

    @Test
    void doneStateRoundTrips() throws Exception {
        TableMeta t = table("dbo", "T", col(1, "Id", "int", true));
        FakeReader reader = new FakeReader();
        reader.put("dbo.T", Collections.singletonList(Collections.singletonList(row(1))));
        SnapshotPhase phase = new SnapshotPhase(Collections.singletonList(t), reader, 0L);
        phase.setAnchorLsn("00000026:00000420:0001");
        phase.nextBatch();
        phase.advanceTable();
        assertTrue(phase.isDone());

        SnapshotPhase restored = SnapshotPhase.fromJson(
                Collections.singletonList(t), reader, 0L, phase.toJson());
        assertTrue(restored.isDone());
        assertNotNull(restored.getAnchorLsn());
    }

    @Test
    void compositePkCursorEncodesAllColumns() throws Exception {
        TableMeta t = table("dbo", "T",
                col(1, "A", "int", true), col(2, "B", "nvarchar", true));
        FakeReader reader = new FakeReader();
        reader.put("dbo.T", Collections.singletonList(Collections.singletonList(
                new LinkedHashMap<String, Object>() {{
                    put("A", 5);
                    put("B", "x");
                }})));

        SnapshotPhase phase = new SnapshotPhase(Collections.singletonList(t), reader, 0L);
        List<Map<String, Object>> batch = phase.nextBatch();
        phase.advanceCursor(batch);
        // column_id order: A then B
        assertEquals(Arrays.asList("5", "x"), phase.getLastPkWire());
    }

    @Test
    void nullJsonStartsFresh() throws Exception {
        TableMeta t = table("dbo", "T", col(1, "Id", "int", true));
        SnapshotPhase phase = SnapshotPhase.fromJson(
                Collections.singletonList(t), new FakeReader(), 0L, null);
        assertFalse(phase.isDone());
        assertNull(phase.getAnchorLsn());
        assertEquals(0, phase.getTableIndex());
        assertNull(phase.getLastPkWire());
    }
}
