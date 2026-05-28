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
    private final boolean primaryKey;    // true => part of the table's primary key

    public ColumnMeta(int columnId, String name, int systemTypeId, String typeName,
                      int maxLength, int precision, int scale, boolean nullable,
                      boolean isFixed, int fixedOffset, int fixedLength,
                      int varIndex, int nullBitPosition,
                      boolean supported, String unsupportedReason,
                      boolean primaryKey) {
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
    }

    public int getColumnId() { return columnId; }
    public String getName() { return name; }
    public int getSystemTypeId() { return systemTypeId; }
    public String getTypeName() { return typeName; }
    public int getMaxLength() { return maxLength; }
    public int getPrecision() { return precision; }
    public int getScale() { return scale; }
    public boolean isNullable() { return nullable; }
    public boolean isFixed() { return isFixed; }
    public int getFixedOffset() { return fixedOffset; }
    public int getFixedLength() { return fixedLength; }
    public int getVarIndex() { return varIndex; }
    public int getNullBitPosition() { return nullBitPosition; }
    public boolean isSupported() { return supported; }
    public String getUnsupportedReason() { return unsupportedReason; }
    public boolean isPrimaryKey() { return primaryKey; }
}
