package com.neuf.mssqllogsync.decode;

import com.neuf.mssqllogsync.event.ChangeEvent;
import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

/**
 * Decodes an uncompressed SQL Server row (FixedVar layout) into a column-name map.
 *
 * <p>Layout:
 * <pre>
 *   TagA(1) TagB(1) Fsize(2)   -- header
 *   FixedData[Fsize - 4]       -- fixed-length columns
 *   NCol(2)
 *   NullBitmap[ceil(NCol/8)]
 *   (if TagA bit 5 set)
 *     VarCount(2)
 *     VarOffsetArray[2 * VarCount]  -- end-offset of each var col, relative to row start
 *     VarData
 * </pre>
 *
 * <p>Compressed (CD) record format is NOT supported in v1; we detect it via TagA
 * and return {@code null} so the caller can skip-with-warn.
 */
public final class RowDecoder {

    private static final Logger LOG = LoggerFactory.getLogger(RowDecoder.class);
    private static final int TAG_A_VARIABLE_COLS = 0x20; // bit 5
    private static final int TAG_A_NULL_BITMAP   = 0x10; // bit 4
    private static final int TAG_A_TYPE_MASK     = 0x0E; // bits 1-3

    private RowDecoder() {}

    /**
     * @return a column-name -> value map, or {@code null} when the row cannot be decoded
     *         (compressed record, unexpected NCol, truncated buffer...).
     */
    public static Map<String, Object> decode(TableMeta meta, byte[] row) {
        if (row == null || row.length < 4) {
            LOG.warn("Row buffer too short for table {}", meta.fullName());
            return null;
        }
        int tagA = row[0] & 0xFF;
        int recordType = (tagA & TAG_A_TYPE_MASK) >>> 1;
        // 0 = primary, 5 = forwarding stub, 7 = ghost (still has primary layout)
        if (recordType != 0 && recordType != 7) {
            LOG.warn("Skip non-primary record (type={}) for table {}", recordType, meta.fullName());
            return null;
        }
        // CD record sets bit 6 (0x40). We do not support compression in v1.
        if ((tagA & 0x40) != 0) {
            LOG.warn("Skip compressed (CD) record for table {} - v1 limitation", meta.fullName());
            return null;
        }

        boolean hasVar       = (tagA & TAG_A_VARIABLE_COLS) != 0;
        boolean hasNullBmp   = (tagA & TAG_A_NULL_BITMAP) != 0;

        int fsize = HexUtil.readU16LE(row, 2);
        int fixedDataOff = 4;
        int fixedDataLen = fsize - 4;
        if (fsize < 4 || fsize > row.length) {
            LOG.warn("Bad Fsize={} for row length={} table={}", fsize, row.length, meta.fullName());
            return null;
        }

        int ncolOff = fsize;
        if (ncolOff + 2 > row.length) {
            LOG.warn("Truncated row before NCol, table={}", meta.fullName());
            return null;
        }
        int ncol = HexUtil.readU16LE(row, ncolOff);
        if (ncol != meta.getColumnCount()) {
            // Heap may carry physical column drift after ALTER. v1 logs and continues with min.
            LOG.warn("NCol mismatch: row has {} cols but meta has {} for table {}",
                    ncol, meta.getColumnCount(), meta.fullName());
        }
        int nullBmpLen = hasNullBmp ? ((ncol + 7) >>> 3) : 0;
        int nullBmpOff = ncolOff + 2;
        if (nullBmpOff + nullBmpLen > row.length) {
            LOG.warn("Truncated row before null bitmap, table={}", meta.fullName());
            return null;
        }
        byte[] nullBmp = new byte[nullBmpLen];
        System.arraycopy(row, nullBmpOff, nullBmp, 0, nullBmpLen);

        int varCount = 0;
        int[] varEndOffsets = new int[0];
        int varDataStart = nullBmpOff + nullBmpLen;
        if (hasVar) {
            if (varDataStart + 2 > row.length) {
                LOG.warn("Truncated row before VarCount, table={}", meta.fullName());
                return null;
            }
            varCount = HexUtil.readU16LE(row, varDataStart);
            varEndOffsets = new int[varCount];
            int arrOff = varDataStart + 2;
            if (arrOff + 2 * varCount > row.length) {
                LOG.warn("Truncated VarOffsetArray, table={}", meta.fullName());
                return null;
            }
            for (int i = 0; i < varCount; i++) {
                int v = HexUtil.readU16LE(row, arrOff + 2 * i);
                // strip the high "complex column" flag bit; rows containing complex columns
                // (row-overflow, replica) are skipped below by length check
                varEndOffsets[i] = v & 0x7FFF;
            }
            varDataStart = arrOff + 2 * varCount;
        }

        Map<String, Object> out = ChangeEvent.newRow();

        for (ColumnMeta col : meta.getColumnsPhysical()) {
            if (!col.isSupported()) {
                out.put(col.getName(), "<skip:" + col.getUnsupportedReason() + ">");
                continue;
            }
            int bitPos = col.getNullBitPosition();
            if (hasNullBmp && nullBmpLen > 0 && HexUtil.bitSet(nullBmp, bitPos)) {
                out.put(col.getName(), null);
                continue;
            }
            try {
                if (col.isFixed()) {
                    int off = fixedDataOff + col.getFixedOffset();
                    int len = col.getFixedLength();
                    if (off + len > fixedDataOff + fixedDataLen) {
                        LOG.warn("Column {} extends past fixed area in table {}", col.getName(), meta.fullName());
                        out.put(col.getName(), null);
                        continue;
                    }
                    out.put(col.getName(), TypeCodec.decode(col, row, off, len));
                } else {
                    int vi = col.getVarIndex();
                    if (vi >= varCount) {
                        // Var column absent (NULL-equivalent for trailing optional cols)
                        out.put(col.getName(), null);
                        continue;
                    }
                    int start = (vi == 0) ? varDataStart : varEndOffsets[vi - 1];
                    int end   = varEndOffsets[vi];
                    if (end > row.length || start > end) {
                        LOG.warn("Bad var bounds [{},{}) for col {} in {}", start, end, col.getName(), meta.fullName());
                        out.put(col.getName(), null);
                        continue;
                    }
                    out.put(col.getName(), TypeCodec.decode(col, row, start, end - start));
                }
            } catch (Exception ex) {
                LOG.warn("Decode column {} of table {} failed: {}", col.getName(), meta.fullName(), ex.toString());
                out.put(col.getName(), "<decode-error>");
            }
        }
        return out;
    }

    /**
     * Decodes only the primary-key columns of the row. Used by DELETE events when
     * {@code source.output.delete.mode = pk-only}. Falls back to {@link #decode(TableMeta, byte[])}
     * for tables that have no primary key declared.
     */
    public static Map<String, Object> decodePk(TableMeta meta, byte[] row) {
        if (!meta.hasPrimaryKey()) {
            // No PK on the table; pk-only is meaningless, emit full row instead.
            return decode(meta, row);
        }
        Map<String, Object> all = decode(meta, row);
        if (all == null) return null;
        Map<String, Object> pkOnly = ChangeEvent.newRow();
        for (ColumnMeta c : meta.getPrimaryKeyColumns()) {
            pkOnly.put(c.getName(), all.get(c.getName()));
        }
        return pkOnly;
    }
}
