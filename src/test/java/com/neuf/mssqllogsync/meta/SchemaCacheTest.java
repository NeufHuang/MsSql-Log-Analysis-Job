package com.neuf.mssqllogsync.meta;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class SchemaCacheTest {

    @Test
    void replaceUpdatesAllLookupIndexes() {
        SchemaCache cache = new SchemaCache();
        TableMeta oldMeta = table(1L, 2L, 3L, "dbo", "T", 1);
        TableMeta newMeta = table(10L, 20L, 30L, "dbo", "T", 2);
        cache.add(oldMeta);

        cache.replace(newMeta);

        assertNull(cache.findByAllocUnit(3L));
        assertNull(cache.findByPartition(2L));
        assertNull(cache.findByObjectId(1L));
        assertEquals(newMeta, cache.findByAllocUnit(30L));
        assertEquals(newMeta, cache.findByPartition(20L));
        assertEquals(newMeta, cache.findByObjectId(10L));
        assertEquals(newMeta, cache.findByFullName("dbo", "T"));
    }

    private static TableMeta table(long objectId, long partitionId, long allocationUnitId,
                                   String schema, String table, int columnCount) {
        List<ColumnMeta> columns = columnCount == 1
                ? List.of(col(1, "Id", true))
                : List.of(col(1, "Id", true), col(2, "Name", false));
        return new TableMeta(objectId, partitionId, allocationUnitId, schema, table, columns);
    }

    private static ColumnMeta col(int id, String name, boolean pk) {
        return new ColumnMeta(id, name, 56, "int", 4, 10, 0, false,
                true, (id - 1) * 4, 4, -1, id - 1, true, null, pk);
    }
}
