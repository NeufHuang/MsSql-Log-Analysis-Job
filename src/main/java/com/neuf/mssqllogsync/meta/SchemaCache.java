package com.neuf.mssqllogsync.meta;

import java.io.Serializable;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * In-memory cache mapping AllocationUnitId (the key fn_dblog exposes) to {@link TableMeta}.
 */
public class SchemaCache implements Serializable {
    private static final long serialVersionUID = 1L;

    private final Map<Long, TableMeta> byAllocUnit = new HashMap<>();
    private final Map<Long, TableMeta> byPartition = new HashMap<>();
    private final Map<String, TableMeta> byFullName = new HashMap<>();

    public void add(TableMeta meta) {
        byAllocUnit.put(meta.getAllocationUnitId(), meta);
        byPartition.put(meta.getPartitionId(), meta);
        byFullName.put(meta.fullName(), meta);
    }

    public TableMeta findByAllocUnit(long id) {
        return byAllocUnit.get(id);
    }

    public TableMeta findByPartition(long id) {
        return byPartition.get(id);
    }

    /** Lookup by "schema.table"; useful for keyBy(table)-routed downstream operators. */
    public TableMeta findByFullName(String schema, String table) {
        if (schema == null || table == null) return null;
        return byFullName.get(schema + "." + table);
    }

    public Collection<TableMeta> all() {
        return Collections.unmodifiableCollection(byAllocUnit.values());
    }

    public Collection<Long> allocUnitIds() {
        return Collections.unmodifiableSet(byAllocUnit.keySet());
    }

    public int size() {
        return byAllocUnit.size();
    }
}
