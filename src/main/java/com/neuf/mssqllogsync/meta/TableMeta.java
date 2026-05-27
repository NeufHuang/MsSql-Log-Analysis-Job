package com.neuf.mssqllogsync.meta;

import java.io.Serializable;
import java.util.Collections;
import java.util.List;

/**
 * Per-table metadata used by the row decoder.
 */
public class TableMeta implements Serializable {
    private static final long serialVersionUID = 1L;

    private final long objectId;
    private final long partitionId;
    private final long allocationUnitId;   // hobt -> alloc unit (in-row data)
    private final String schemaName;
    private final String tableName;
    /** Columns ordered by physical layout: fixed-length first (by column_id), then variable (by column_id). */
    private final List<ColumnMeta> columnsPhysical;
    /** Total declared columns (= NCol expected in row). */
    private final int columnCount;

    public TableMeta(long objectId, long partitionId, long allocationUnitId,
                     String schemaName, String tableName,
                     List<ColumnMeta> columnsPhysical) {
        this.objectId = objectId;
        this.partitionId = partitionId;
        this.allocationUnitId = allocationUnitId;
        this.schemaName = schemaName;
        this.tableName = tableName;
        this.columnsPhysical = Collections.unmodifiableList(columnsPhysical);
        this.columnCount = columnsPhysical.size();
    }

    public long getObjectId() { return objectId; }
    public long getPartitionId() { return partitionId; }
    public long getAllocationUnitId() { return allocationUnitId; }
    public String getSchemaName() { return schemaName; }
    public String getTableName() { return tableName; }
    public List<ColumnMeta> getColumnsPhysical() { return columnsPhysical; }
    public int getColumnCount() { return columnCount; }

    public String fullName() {
        return schemaName + "." + tableName;
    }
}
