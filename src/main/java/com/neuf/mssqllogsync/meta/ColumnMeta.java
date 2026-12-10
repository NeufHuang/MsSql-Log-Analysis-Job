package com.neuf.mssqllogsync.meta;

import java.io.Serializable;

/**
 * Column metadata for decoding the SQL Server FixedVar row format.
 *
 * <p>SQL Server stores fixed-length columns first (in column_id order),
 * then variable-length columns (also in column_id order). For each column
 * we therefore know whether it lives in the fixed area or the var area,
 * plus an index within that area.
 *
 * <p>{@code nullBitPosition} is the 0-based bit position in the row's null bitmap;
 * v1 uses the position in the original column order (column_id - 1).
 */
public class ColumnMeta implements Serializable {
    private static final long serialVersionUID = 1L;

    private final int columnId;          // 1-based column_id from sys.columns
    private final String name;
    private final int systemTypeId;      // sys.columns.system_type_id
    private final String typeName;       // sys.types.name (resolved type)
    private final int maxLength;         // sys.columns.max_length (bytes; -1 = max)
    private final int precision;         // for decimal/numeric
    private final int scale;
    private final boolean nullable;
    private final boolean isFixed;       // true => stored in fixed area
    private final int fixedOffset;       // offset within fixed data buffer (excludes 4-byte header), valid when isFixed
    private final int fixedLength;       // declared bytes when isFixed
    private final int varIndex;          // 0-based index in variable area, valid when !isFixed
    private final int nullBitPosition;   // 0-based bit position in null bitmap
    private final boolean supported;     // false => skip but keep slot
    private final String unsupportedReason;
    private final int bitPosition;      // 0-based bit index in packed byte; -1 = non-bit
    private final boolean primaryKey;   // true => part of the table's primary key
    private final boolean sparse;       // true => SPARSE column, serialized via the sparse vector

    public ColumnMeta(int columnId, String name, int systemTypeId, String typeName,
                      int maxLength, int precision, int scale, boolean nullable,
                      boolean isFixed, int fixedOffset, int fixedLength,
                      int varIndex, int nullBitPosition,
                      boolean supported, String unsupportedReason,
                      boolean primaryKey) {
        this(columnId, name, systemTypeId, typeName, maxLength, precision, scale, nullable,
                isFixed, fixedOffset, fixedLength, varIndex, nullBitPosition, supported,
                unsupportedReason, primaryKey, -1);
    }

    public ColumnMeta(int columnId, String name, int systemTypeId, String typeName,
                      int maxLength, int precision, int scale, boolean nullable,
                      boolean isFixed, int fixedOffset, int fixedLength,
                      int varIndex, int nullBitPosition,
                      boolean supported, String unsupportedReason,
                      boolean primaryKey, int bitPosition) {
        this.columnId = columnId;
        this.name = name;
        this.systemTypeId = systemTypeId;
        this.typeName = typeName;
        this.maxLength = maxLength;
        this.precision = precision;
        this.scale = scale;
        this.nullable = nullable;
        this.isFixed = isFixed;
        this.fixedOffset = fixedOffset;
        this.fixedLength = fixedLength;
        this.varIndex = varIndex;
        this.nullBitPosition = nullBitPosition;
        this.supported = supported;
        this.unsupportedReason = unsupportedReason;
        this.primaryKey = primaryKey;
        this.bitPosition = bitPosition;
        this.sparse = false;
    }

    /** Full constructor, including the sparse flag. */
    public ColumnMeta(int columnId, String name, int systemTypeId, String typeName,
                      int maxLength, int precision, int scale, boolean nullable,
                      boolean isFixed, int fixedOffset, int fixedLength,
                      int varIndex, int nullBitPosition,
                      boolean supported, String unsupportedReason,
                      boolean primaryKey, int bitPosition, boolean sparse) {
        this.columnId = columnId;
        this.name = name;
        this.systemTypeId = systemTypeId;
        this.typeName = typeName;
        this.maxLength = maxLength;
        this.precision = precision;
        this.scale = scale;
        this.nullable = nullable;
        this.isFixed = isFixed;
        this.fixedOffset = fixedOffset;
        this.fixedLength = fixedLength;
        this.varIndex = varIndex;
        this.nullBitPosition = nullBitPosition;
        this.supported = supported;
        this.unsupportedReason = unsupportedReason;
        this.primaryKey = primaryKey;
        this.bitPosition = bitPosition;
        this.sparse = sparse;
    }

    public int getColumnId() { return columnId; }
    public String getName() { return name; }
    public int getSystemTypeId() { return systemTypeId; }
    public String getTypeName() { return typeName; }
    public int getMaxLength() { return maxLength; }
    public int getPrecision() { return precision; }
    public int getScale() { return scale; }
    /** 0-based bit index within the packed fixed-area byte; -1 when not a packed bit column. */
    public int getBitPosition() { return bitPosition; }
    public boolean isNullable() { return nullable; }
    public boolean isFixed() { return isFixed; }
    public int getFixedOffset() { return fixedOffset; }
    public int getFixedLength() { return fixedLength; }
    public int getVarIndex() { return varIndex; }
    public int getNullBitPosition() { return nullBitPosition; }
    public boolean isSupported() { return supported; }
    public String getUnsupportedReason() { return unsupportedReason; }
    public boolean isPrimaryKey() { return primaryKey; }
    /** True for a SPARSE column: its value lives in the sparse vector, not in the row body. */
    public boolean isSparse() { return sparse; }

    /**
     * True when this column owns no physical row slot at all: no NCol entry, no fixed
     * bytes, no VarOffsetArray entry.
     *
     * <p>SPARSE columns are excluded here because they are handled (and skipped) by name
     * in the decoder; this predicate covers the remaining slot-less kinds, chiefly
     * COLUMN_SET. Verified on SQL Server 2019: a table with three ordinary/sparse columns
     * plus one COLUMN_SET writes NCol=1, and marking it as if it consumed a slot shifts
     * every subsequent column by one.
     */
    public boolean hasNoRowSlot() {
        return isColumnSet();
    }

    /** True for a COLUMN_SET column (xml COLUMN_SET FOR ALL_SPARSE_COLUMNS). */
    public boolean isColumnSet() {
        return !supported && "column_set".equals(unsupportedReason);
    }
}
