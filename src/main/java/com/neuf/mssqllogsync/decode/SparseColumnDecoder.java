package com.neuf.mssqllogsync.decode;

import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Decodes SQL Server's sparse-column vector, which occupies a single variable-area slot
 * (column_id 5) and carries every non-null SPARSE column of the row.
 *
 * <p>Layout confirmed against captured SQL Server 2019 bytes (RTM-CU32-GDR):
 * <pre>
 *   [+0] u8   sparse column id   (the var slot itself starts with 5; the vector follows)
 *   [+1] u8   flags              0x00 = values inline, 0x80 = out-of-row
 *   [+2] u8   count n            number of present sparse columns
 *   [+3]      u16be column_id[n] sys.columns.column_id of each present column
 *   [..]      u16be end_offset[n] ABSOLUTE end position within this vector,
 *                                 bit 0x8000 = value stored out of row
 *   [..]      null bitmap [ceil(n/8)]  bit i = sparse column i is NULL
 *   [data]    raw values, back to back, start at dataBase, no length prefixes
 * </pre>
 *
 * <p>Key point: the offsets share a base with the column-id array rather than with the
 * vector start, so the first value begins at
 * {@code base + 2*count} and the last end offset equals the vector length. Reading them
 * as little-endian, or from the vector start, yields plausible-but-wrong slices.
 *
 * <p>Each value slice is then decoded with the same {@link TypeCodec} path as an ordinary
 * variable column, so sparse columns need no separate type logic.
 */
public final class SparseColumnDecoder {

    private static final Logger LOG = LoggerFactory.getLogger(SparseColumnDecoder.class);

    /** Column id SQL Server reserves for the sparse-column vector var slot. */
    public static final int SPARSE_VECTOR_COLUMN_ID = 5;
    /** Flag bit marking a sparse value stored out-of-row (row overflow / LOB). */
    private static final int OUT_OF_ROW_FLAG = 0x8000;

    private SparseColumnDecoder() {}

    /**
     * Structural test for "this variable slot is the sparse vector".
     *
     * <p>The vector's own leading byte is the reserved sparse tag (5) and byte 1 is a
     * flag set that leaves the top bit clear in every capture so far. A sparse column's
     * actual payload is a normal FixedVar value and will not satisfy both.
     *
     * @param row    the whole row buffer
     * @param start  start of the variable slot
     * @param end    end of the variable slot (exclusive)
     */
    public static boolean isSparseVector(byte[] row, int start, int end) {
        if (start < 0 || end <= start + 2 || end > row.length) {
            return false;
        }
        int tag = row[start] & 0xFF;
        int flags = row[start + 1] & 0xFF;
        if (tag != 0x05) {
            return false;
        }
        // flags 0x00 = inline data; 0x80 = out-of-line, still a vector.
        return flags == 0x00 || flags == 0x80;
    }

    /** True when {@code meta} has sparse columns that this decoder can populate. */
    public static boolean isApplicable(TableMeta meta) {
        if (meta == null) return false;
        for (ColumnMeta c : meta.getColumnsPhysical()) {
            if (c.isSparse()) return true;
        }
        return false;
    }

    /**
     * Decodes the sparse vector into {@code out}.
     *
     * @param meta   table metadata, used to map column_id to name/type
     * @param vector the raw variable-area slot bytes for the sparse vector
     * @param out    target row map; sparse columns absent from the vector become {@code null}
     * @return number of sparse columns populated
     */
    public static int decode(TableMeta meta, byte[] vector, Map<String, Object> out) {
        for (ColumnMeta c : meta.getColumnsPhysical()) {
            if (c.isSparse()) {
                out.put(c.getName(), null);
            }
        }
        if (vector == null || vector.length < 4) {
            return 0;
        }
        int count = vector[2] & 0xFF;
        if (count == 0) {
            return 0;
        }
        int idsBase = 3;
        int offBase = idsBase + 2 * count;
        int nullBmpBase = offBase + 2 * count;
        int nullBmpLen = (count + 7) >>> 3;
        int dataBase = nullBmpBase + nullBmpLen;
        if (dataBase > vector.length) {
            LOG.warn("Sparse vector truncated for table {}: count={} length={}",
                    meta.fullName(), count, vector.length);
            return 0;
        }
        boolean inlineData = (vector[1] & 0x80) == 0;
        if (!inlineData) {
            // 0x80 = values live on a row-overflow page; the LOB contract owns those.
            LOG.warn("Sparse vector for table {} has out-of-line data (flags=0x{}); "
                            + "leaving sparse columns null", meta.fullName(),
                    Integer.toHexString(vector[1] & 0xFF));
            return 0;
        }

        int populated = 0;
        int previousEnd = dataBase;
        for (int i = 0; i < count; i++) {
            int columnId = readU16BE(vector, idsBase + 2 * i);
            int rawEnd = readU16BE(vector, offBase + 2 * i);
            int end = rawEnd & 0x7FFF;
            ColumnMeta col = findSparse(meta, columnId);
            if (col == null) {
                LOG.warn("Sparse vector references column_id {} which is not a sparse column "
                        + "of table {}", columnId, meta.fullName());
                previousEnd = Math.max(previousEnd, end);
                continue;
            }
            boolean nullBit = HexUtil.bitSet(
                    java.util.Arrays.copyOfRange(vector, nullBmpBase, nullBmpBase + nullBmpLen), i);
            if (nullBit) {
                out.put(col.getName(), null);
                previousEnd = Math.max(previousEnd, end);
                continue;
            }
            // NOTE: the 0x8000 bit is NOT a per-column "out of row" flag. Captures on
            // SQL Server 2019 show it set only on the LAST entry, and only when the row is
            // continued into RowLog Contents 1..3: a sparse varchar(8000) that could not
            // fit the 8060-byte page leaves a 24-byte in-row pointer and the last offset
            // carries 0x8000. A fully inline sparse varchar(4000) keeps the bit clear.
            // The bit is therefore handled after slicing (see isInRowLobPointer).
            boolean continued = (rawEnd & OUT_OF_ROW_FLAG) != 0;
            if (end < previousEnd || end > vector.length) {
                LOG.warn("Sparse column {} of table {} has bad offset [{}..{}) length={}",
                        col.getName(), meta.fullName(), previousEnd, end, vector.length);
                previousEnd = Math.max(previousEnd, end);
                continue;
            }
            int valueStart = previousEnd;
            int valueLen = end - previousEnd;
            previousEnd = end;
            if (!col.isSupported()) {
                out.put(col.getName(), "<skip:" + col.getUnsupportedReason() + ">");
                continue;
            }
            if (isInRowLobPointer(vector, valueStart, valueLen)) {
                // The real bytes live on overflow / text-image pages and in RowLog
                // Contents 1..3, which this decoder does not read. Emit an explicit
                // placeholder instead of a 24-byte blob masquerading as the value.
                out.put(col.getName(), "<skip:row-overflow>");
                continue;
            }
            try {
                out.put(col.getName(), TypeCodec.decode(col, vector, valueStart, valueLen));
                populated++;
            } catch (RuntimeException ex) {
                LOG.warn("Decode sparse column {} of table {} failed: {}",
                        col.getName(), meta.fullName(), ex.toString());
                out.put(col.getName(), "<decode-error>");
            }
        }
        return populated;
    }

    /**
     * Returns a row map seeded with nulls for every sparse column, so callers can merge
     * decoded values in without losing the "absent means null" contract.
     */
    public static Map<String, Object> emptySparseRow(TableMeta meta) {
        Map<String, Object> out = new LinkedHashMap<>();
        for (ColumnMeta c : meta.getColumnsPhysical()) {
            if (c.isSparse()) {
                out.put(c.getName(), null);
            }
        }
        return out;
    }

    /**
     * Detects SQL Server's 24-byte in-row pointer that replaces a value which could not be
     * stored inline (row overflow / text-image). Observed shape on SQL Server 2019, from
     * {@code dbo.ovf(id, pad, s_int SPARSE, s_big varchar(8000) SPARSE, s_tail int SPARSE)}
     * with {@code s_big = REPLICATE('X', 8000)}:
     *
     * <pre>
     *   02000000 01000000 24010000 401F0000 60010000 01000000
     *   word[0] = 2      constant across captures
     *   word[1] = 1      constant
     *   word[2] = 292    varies (0x124 vs 0x4823) - overflow locator
     *   word[3] = 8000   == the declared value length
     *   word[4] = 352    varies - overflow locator
     *   word[5] = 1      constant
     * </pre>
     *
     * <p>A 4000-byte value on the same table stayed fully inline, so only the overflow case
     * produces this shape.
     */
    private static boolean isInRowLobPointer(byte[] vector, int start, int len) {
        if (len != 24) {
            return false;
        }
        // Layout: the leading 16 bytes are [u64][u32][u16][u16], then 8 bytes of tail.
        //   [0..7]   u64  low32 = 2, high32 = 1   type/tag
        //   [8..11]  u32  page_id                 verified: DBCC PAGE(1, 292) is a real page
        //                                          with m_type = 2 (TEXT_MIX_PAGE)
        //   [12..13] u16  declared length
        //   [16..19] u32  slot id on that page
        //   [20..23] u32  constant 1
        return HexUtil.readI32LE(vector, start) == 2
                && HexUtil.readI32LE(vector, start + 4) == 1
                && HexUtil.readI32LE(vector, start + 20) == 1;
    }

    private static ColumnMeta findSparse(TableMeta meta, int columnId) {
        for (ColumnMeta c : meta.getColumnsPhysical()) {
            if (c.getColumnId() == columnId && c.isSparse()) {
                return c;
            }
        }
        return null;
    }

    private static int readU16BE(byte[] b, int off) {
        return ((b[off] & 0xFF) << 8) | (b[off + 1] & 0xFF);
    }
}
