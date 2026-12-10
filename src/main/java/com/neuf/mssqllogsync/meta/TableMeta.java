package com.neuf.mssqllogsync.meta;

import java.io.Serializable;
import java.util.ArrayList;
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
    /** Decision artifact computed at load time: does this table need source-side enrich? */
    private final EnrichPlan enrichPlan;

    public TableMeta(long objectId, long partitionId, long allocationUnitId,
                     String schemaName, String tableName,
                     List<ColumnMeta> columnsPhysical) {
        this.objectId = objectId;
        this.partitionId = partitionId;
        this.allocationUnitId = allocationUnitId;
        this.schemaName = schemaName;
        this.tableName = tableName;
        this.columnsPhysical = Collections.unmodifiableList(columnsPhysical);
        // A row's trailing NCol counts only columns that own a real FixedVar slot.
        // Two kinds own none:
        //   - SPARSE: values live inside the sparse vector (var slot column_id 5).
        //     Verified on SQL Server 2019: dbo.sp1 with 6 columns (id, pad and four SPARSE
        //     columns) writes NCol=2.
        //   - COLUMN_SET: an xml COLUMN_SET FOR ALL_SPARSE_COLUMNS view over those same
        //     values. Verified on SQL Server 2019: dbo.cs1 with 4 columns
        //     (id, s_int SPARSE, s_vc SPARSE, cs COLUMN_SET) writes NCol=1.
        // Counting either one makes every row look like schema drift.
        int slots = 0;
        for (ColumnMeta c : columnsPhysical) {
            if (!c.isSparse() && !c.hasNoRowSlot()) {
                slots++;
            }
        }
        this.columnCount = slots;
        this.enrichPlan = EnrichPlan.compute(this.columnsPhysical);
    }

    public long getObjectId() { return objectId; }
    public long getPartitionId() { return partitionId; }
    public long getAllocationUnitId() { return allocationUnitId; }
    public String getSchemaName() { return schemaName; }
    public String getTableName() { return tableName; }
    public List<ColumnMeta> getColumnsPhysical() { return columnsPhysical; }
    public int getColumnCount() { return columnCount; }
    public EnrichPlan getEnrichPlan() { return enrichPlan; }

    public String fullName() {
        return schemaName + "." + tableName;
    }

    /** Primary-key columns in {@code column_id} order; empty list when no PK declared. */
    public List<ColumnMeta> getPrimaryKeyColumns() {
        List<ColumnMeta> pk = new ArrayList<>();
        for (ColumnMeta c : columnsPhysical) {
            if (c.isPrimaryKey()) pk.add(c);
        }
        pk.sort((a, b) -> Integer.compare(a.getColumnId(), b.getColumnId()));
        return pk;
    }

    public boolean hasPrimaryKey() {
        for (ColumnMeta c : columnsPhysical) {
            if (c.isPrimaryKey()) return true;
        }
        return false;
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

    // ------------------------------------------------------------------
    // EnrichPlan: per-table decision about whether source-side enrich
    // (lazy fetch, planned for v3) needs to run for events of this table.
    // Computed once at load time and serialised with TableMeta.
    // ------------------------------------------------------------------
    public static final class EnrichPlan implements Serializable {
        private static final long serialVersionUID = 1L;

        public final boolean hasVariableColumns;
        public final boolean hasUnsupportedColumns;
        /** True when an UPDATE event MAY produce a partially-decoded payload. */
        public final boolean updateMayBePartial;
        /** True when DELETE needs full-row anyway (always false: contents0 is self-contained). */
        public final boolean deleteNeedsEnrich = false;

        private EnrichPlan(boolean hasVariableColumns, boolean hasUnsupportedColumns,
                           boolean updateMayBePartial) {
            this.hasVariableColumns = hasVariableColumns;
            this.hasUnsupportedColumns = hasUnsupportedColumns;
            this.updateMayBePartial = updateMayBePartial;
        }

        static EnrichPlan compute(List<ColumnMeta> cols) {
            boolean hasVar = false;
            boolean hasUnsupported = false;
            for (ColumnMeta c : cols) {
                if (!c.isSupported()) { hasUnsupported = true; continue; }
                if (!c.isFixed()) hasVar = true;
            }
            // UPDATE may be partial whenever variable columns exist (their slice can land
            // outside any single decodable column) or unsupported columns are present.
            boolean updatePartial = hasVar || hasUnsupported;
            return new EnrichPlan(hasVar, hasUnsupported, updatePartial);
        }

        @Override
        public String toString() {
            return "EnrichPlan{hasVar=" + hasVariableColumns
                    + ", hasUnsupported=" + hasUnsupportedColumns
                    + ", updateMayBePartial=" + updateMayBePartial
                    + ", deleteNeedsEnrich=" + deleteNeedsEnrich + "}";
        }
    }
}
