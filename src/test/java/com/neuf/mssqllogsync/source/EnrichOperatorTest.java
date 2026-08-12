package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.config.SyncConfig;
import com.neuf.mssqllogsync.event.ChangeEvent;
import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.SchemaCache;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EnrichOperatorTest {

    @Test
    void missingCurrentRowIsSkippedInsteadOfDowngradedToRawUpdate() throws Exception {
        SchemaCache cache = new SchemaCache();
        cache.add(table());
        EnrichOperator op = new EnrichOperator(new SyncConfig(), cache, fetcher(null));
        ChangeEvent event = partialUpdate();
        List<ChangeEvent> collected = new ArrayList<>();

        op.flatMap(event, collector(collected));

        assertTrue(collected.isEmpty());
    }

    @Test
    void fetchedCurrentRowEmitsLatestStateUpdate() throws Exception {
        SchemaCache cache = new SchemaCache();
        cache.add(table());
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("Id", 7);
        row.put("Name", "latest");
        EnrichOperator op = new EnrichOperator(new SyncConfig(), cache, fetcher(row));
        ChangeEvent event = partialUpdate();
        List<ChangeEvent> collected = new ArrayList<>();

        op.flatMap(event, collector(collected));

        assertEquals(1, collected.size());
        assertEquals("latest", collected.get(0).getAfter().get("Name"));
        assertEquals(Map.of("Id", 7), collected.get(0).getPrimaryKey());
    }

    @Test
    void nonEnrichEventPassesThrough() throws Exception {
        SchemaCache cache = new SchemaCache();
        cache.add(table());
        EnrichOperator op = new EnrichOperator(new SyncConfig(), cache, fetcher(null));
        ChangeEvent insert = ChangeEvent.insert("dbo", "T", "lsn2", "tx1", Map.of("Id", 8));
        List<ChangeEvent> collected = new ArrayList<>();

        op.flatMap(insert, collector(collected));

        assertEquals(List.of(insert), collected);
    }

    private static ChangeEvent partialUpdate() {
        Map<String, Object> raw = new LinkedHashMap<>();
        raw.put("operation", "LOP_MODIFY_COLUMNS");
        ChangeEvent event = ChangeEvent.updateNeedsEnrich("dbo", "T", "lsn1", "tx1", null, raw, new Object[] {7});
        event.setPrimaryKey(Map.of("Id", 7));
        return event;
    }

    private static RowFetcher fetcher(Map<String, Object> row) {
        return new RowFetcher() {
            @Override
            public Map<String, Object> fetchRow(TableMeta meta, Object[] pkValues) {
                return row;
            }

            @Override
            public void close() {
            }
        };
    }

    private static Collector<ChangeEvent> collector(List<ChangeEvent> out) {
        return new Collector<ChangeEvent>() {
            @Override
            public void collect(ChangeEvent record) {
                out.add(record);
            }

            @Override
            public void close() {
            }
        };
    }

    private static TableMeta table() {
        List<ColumnMeta> columns = List.of(
                new ColumnMeta(1, "Id", 56, "int", 4, 10, 0, false,
                        true, 0, 4, -1, 0, true, null, true),
                new ColumnMeta(2, "Name", 231, "nvarchar", 100, 0, 0, true,
                        false, -1, -1, 0, 1, true, null, false)
        );
        return new TableMeta(1L, 2L, 3L, "dbo", "T", columns);
    }
}
