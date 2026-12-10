package com.neuf.mssqllogsync.decode;

import com.neuf.mssqllogsync.event.ChangeEvent;
import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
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
     *         (compressed record, truncated buffer...). Throws {@link SchemaDriftException}
     *         when the row column count differs from cached metadata.
     */
    public static Map<String, Object> decode(TableMeta meta, byte[] row) {
        return decode(meta, row, false);
    }

    public static Map<String, Object> decodeAllowingTrailingExtraColumns(TableMeta meta, byte[] row) {
        return decode(meta, row, true);
    }

    private static Map<String, Object> decode(TableMeta meta, byte[] row, boolean allowTrailingExtraColumns) {
        if (row == null || row.length < 4) {
            LOG.warn("Row buffer too short for table {}", meta.fullName());
            return null;
        }
        int tagA = row[0] & 0xFF;
        // TagA bit0 marks a CD/compressed record (ROW/PAGE compression). Those rows
        // use a completely different layout (CD array + regions) and are decoded by
        // CompressedRowDecoder. Verified on SQL Server 2019.
        if ((tagA & 0x01) != 0) {
            return CompressedRowDecoder.decode(meta, row);
        }
        int recordType = (tagA & TAG_A_TYPE_MASK) >>> 1;
        // 0 = primary, 6 = ghost data, 7 = ghost version (all have primary FixedVar layout)
        if (recordType != 0 && recordType != 6 && recordType != 7) {
            LOG.warn("Skip non-primary record (type={}) for table {}", recordType, meta.fullName());
            return null;
        }
        // Bit 6 (0x40) is the versioning-info flag (RCSI/snapshot isolation) - NOT compression.
        // CD/compressed records are identified via type field bits, not bit 6.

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
        int effectiveCols = ncol;
        if (ncol != meta.getColumnCount()) {
            if (allowTrailingExtraColumns) {
                // Tolerate BOTH directions when a refresh has already happened:
                //  - ncol > meta: row was written after ADD COLUMN but metadata is stale
                //  - ncol < meta: row was written BEFORE ADD COLUMN (old log record), the
                //    current metadata has more columns. Decode the present leading columns
                //    and leave the rest null rather than fail-and-restart-loop forever.
                LOG.warn("Row has {} cols but refreshed metadata has {} for table {}; decoding known columns only",
                        ncol, meta.getColumnCount(), meta.fullName());
                effectiveCols = Math.min(ncol, meta.getColumnCount());
            } else {
                throw new SchemaDriftException(meta.fullName(), meta.getColumnCount(), ncol);
            }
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
        int varRegionStart = nullBmpOff + nullBmpLen;   // first byte of the variable region (VarCount)
        int varDataStart = varRegionStart;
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
                varEndOffsets[i] = HexUtil.readU16LE(row, arrOff + 2 * i);
            }
            varDataStart = arrOff + 2 * varCount;
        }

        Map<String, Object> out = ChangeEvent.newRow();
        int maxNullBit = nullBmpLen * 8;
        // SPARSE columns own no row slot: their values live in the sparse vector carried by
        // the var slot whose column_id is 5. Seed them as null so "absent from the vector"
        // means NULL, then let the vector pass fill in whatever is present.
        for (ColumnMeta c : meta.getColumnsPhysical()) {
            if (c.isSparse()) {
                out.put(c.getName(), null);
            }
        }

        // SPARSE columns share a single variable slot: the vector at column_id 5. That slot
        // belongs to no column in the metadata, so the column loop below never visits it;
        // it must be decoded once, up front, before any per-column work.
        if (SparseColumnDecoder.isApplicable(meta) && hasVar && varCount > 0) {
            // Slot 0 of the variable area is the sparse vector. Its VarOffsetArray entry
            // (0x801F here) carries the ABSOLUTE end position; the slot starts right after
            // the offset array, i.e. at varDataStart.
            int slotStart = varDataStart;
            int slotEnd = varEndOffsets[0] & 0x7FFF;
            // The slot IS the vector: it begins with the sparse column id byte 5, and
            // SparseColumnDecoder consumes that byte as its own header.
            if (slotEnd > slotStart && slotEnd <= row.length
                    && SparseColumnDecoder.isSparseVector(row, slotStart, slotEnd)) {
                SparseColumnDecoder.decode(meta, Arrays.copyOfRange(row, slotStart, slotEnd), out);
            } else if (slotEnd > slotStart && slotEnd <= row.length) {
                LOG.warn("Table {} has sparse columns but var slot 0 is not a sparse vector", meta.fullName());
            }
        }

        int physIdx = 0;
        for (ColumnMeta col : meta.getColumnsPhysical()) {
            if (col.isSparse()) {
                continue;   // populated by SparseColumnDecoder from the vector slot
            }
            // COLUMN_SET (and other no-slot unsupported kinds) own no physical slot: no
            // NCol entry, no fixed bytes, no VarOffsetArray entry. They must be reported
            // as the <skip:...> placeholder WITHOUT advancing physIdx, otherwise every
            // later column's NCol comparison shifts by one. Verified on SQL Server 2019:
            // dbo.cs1(id, s_int SPARSE, s_vc SPARSE, cs xml COLUMN_SET) writes NCol=1.
            if (col.hasNoRowSlot()) {
                out.put(col.getName(), col.isSupported()
                        ? null
                        : "<skip:" + col.getUnsupportedReason() + ">");
                continue;
            }
            if (physIdx >= effectiveCols) {
                out.put(col.getName(), null);
                physIdx++;
                continue;
            }
            if (!col.isSupported()) {
                out.put(col.getName(), "<skip:" + col.getUnsupportedReason() + ">");
                physIdx++;
                continue;
            }
            int bitPos = col.getNullBitPosition();
            // SQL Server's trailing-NULL optimisation: a BitMapSize shorter than the
            // column count means every column at index >= BitMapSize is NULL, even though
            // no bit was written for it: positions >= BitMapSize are all NULL. Without
            // this, the tail columns fall through to the fixed/var area and read garbage.
            if (hasNullBmp && bitPos >= nullBmpLen * 8) {
                out.put(col.getName(), null);
                physIdx++;
                continue;
            }
            if (hasNullBmp && nullBmpLen > 0 && bitPos < maxNullBit && HexUtil.bitSet(nullBmp, bitPos)) {
                out.put(col.getName(), null);
                physIdx++;
                continue;
            }
            try {
                if (col.isFixed()) {
                    int off = fixedDataOff + col.getFixedOffset();
                    int len = col.getFixedLength();
                    if (off + len > fixedDataOff + fixedDataLen) {
                        LOG.warn("Column {} extends past fixed area in table {}", col.getName(), meta.fullName());
                        out.put(col.getName(), null);
                        physIdx++;
                        continue;
                    }
                    out.put(col.getName(), TypeCodec.decode(col, row, off, len));
                } else {
                    if (varEndOffsets.length == 0) {
                        out.put(col.getName(), null);
                        physIdx++;
                        continue;
                    }
                    int vi = col.getVarIndex();
                    if (vi >= varCount) {
                        out.put(col.getName(), null);
                        physIdx++;
                        continue;
                    }
                    int rawEnd = varEndOffsets[vi];
                    int end = rawEnd & 0x7FFF;
                    // VarOffsetArray entries are ABSOLUTE end positions within the row
                    // buffer. Verified on SQL Server 2019: a 31-byte row whose single var
                    // slot is the sparse vector stores 0x801F = end position 31 (== row
                    // length) with the 0x8000 complex/overflow bit set, and the vector
                    // starts at row offset 15.
                    int start = (vi == 0) ? varDataStart : (varEndOffsets[vi - 1] & 0x7FFF);
                    end = end;
                    if ((rawEnd & 0x8000) != 0 || end > row.length) {
                        LOG.warn("Complex column (row-overflow/LOB) {} in table {} - cannot inline-decode",
                                col.getName(), meta.fullName());
                        out.put(col.getName(), "<decode-error:complex-column>");
                        physIdx++;
                        continue;
                    }
                    if (end > row.length || start > end) {
                        LOG.warn("Bad var bounds [{},{}) for col {} in {}", start, end, col.getName(), meta.fullName());
                        out.put(col.getName(), null);
                        physIdx++;
                        continue;
                    }
                    out.put(col.getName(), TypeCodec.decode(col, row, start, end - start));
                }
            } catch (Exception ex) {
                LOG.warn("Decode column {} of table {} failed: {}", col.getName(), meta.fullName(), ex.toString());
                out.put(col.getName(), "<decode-error>");
            }
            physIdx++;
        }
        return out;
    }

    /**
     * Decodes only the primary-key columns of the row. Used by DELETE events when
     * {@code source.output.delete.mode = pk-only}. Falls back to {@link #decode(TableMeta, byte[])}
     * for tables that have no primary key declared.
     */
    public static Map<String, Object> decodePk(TableMeta meta, byte[] row) {
        return decodePk(meta, row, false);
    }

    public static Map<String, Object> decodePkAllowingTrailingExtraColumns(TableMeta meta, byte[] row) {
        return decodePk(meta, row, true);
    }

    private static Map<String, Object> decodePk(TableMeta meta, byte[] row, boolean allowTrailingExtraColumns) {
        if (!meta.hasPrimaryKey()) {
            // No PK on the table; pk-only is meaningless, emit full row instead.
            return decode(meta, row, allowTrailingExtraColumns);
        }
        Map<String, Object> all = decode(meta, row, allowTrailingExtraColumns);
        if (all == null) return null;
        Map<String, Object> pkOnly = ChangeEvent.newRow();
        for (ColumnMeta c : meta.getPrimaryKeyColumns()) {
            pkOnly.put(c.getName(), all.get(c.getName()));
        }
        return pkOnly;
    }
}
