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

    /**
     * Find the fixed-length column whose fixed-area byte range covers {@code rowOffset}.
     *
     * <p>{@code rowOffset} is the byte offset within the entire row (as reported by
     * {@code Offset in Row} in fn_dblog), counted from the row start including the
     * 4-byte header (TagA/TagB/Fsize). Returns {@code null} when the offset falls
     * outside the fixed area or no covering column exists (e.g. variable-length area).
     */
    public ColumnMeta findFixedColumnByRowOffset(int rowOffset) {
        // The fixed data buffer starts at byte 4 of the row (after TagA/TagB/Fsize).
        int fixedAreaOffset = rowOffset - 4;
        if (fixedAreaOffset < 0) return null;
        for (ColumnMeta c : columnsPhysical) {
            if (!c.isFixed()) continue;
            int start = c.getFixedOffset();
            int end = start + c.getFixedLength();
            if (fixedAreaOffset >= start && fixedAreaOffset < end) {
                return c;
            }
        }
        return null;
    }

    /** Return the fixed column whose column_id matches, or {@code null}. */
    public ColumnMeta findByColumnId(int columnId) {
        for (ColumnMeta c : columnsPhysical) {
            if (c.getColumnId() == columnId) return c;
        }
        return null;
    }
}
