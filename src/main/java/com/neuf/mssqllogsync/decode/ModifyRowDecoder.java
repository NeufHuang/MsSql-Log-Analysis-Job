package com.neuf.mssqllogsync.decode;

import com.neuf.mssqllogsync.event.ChangeEvent;
import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Decodes a LOP_MODIFY_ROW log record into a per-column before/after map.
 *
 * <p>LOP_MODIFY_ROW carries:
 * <ul>
 *   <li>{@code Offset in Row}  - byte offset of the modified slice from the row start
 *       (includes the 4-byte FixedVar header TagA/TagB/Fsize)</li>
 *   <li>{@code RowLog Contents 0} - old bytes of the slice</li>
 *   <li>{@code RowLog Contents 1} - new bytes of the slice</li>
 * </ul>
 *
 * <p>SQL Server's WAL records only the bytes that actually changed, so a slice
 * may be SHORTER than the column it lives in (e.g. only 3 of the 5 bytes of a
 * decimal(10,4)). v2 distinguishes two outcomes:
 *
 * <ul>
 *   <li><b>Fully decoded</b> &mdash; slice covers an entire supported fixed-length
 *       column starting at its boundary. {@code before} / {@code after} hold the
 *       decoded column values.</li>
 *   <li><b>Partial</b> &mdash; slice overlaps one fixed-length column but does
 *       not cover it fully. We return the column name plus the offset / length
 *       of the patch within the column so downstream can either log it or fetch
 *       the row from source to apply the patch. Full value reconstruction is
 *       deferred to v3 (row-snapshot cache).</li>
 * </ul>
 */
public final class ModifyRowDecoder {

    private static final Logger LOG = LoggerFactory.getLogger(ModifyRowDecoder.class);

    private ModifyRowDecoder() {}

    /** Outcome of analysing one LOP_MODIFY_ROW slice. */
    public static final class Result {
        /** Non-null when the slice fully covers a single supported column. */
        public final Map<String, ChangeEvent.ColumnChange> fullyDecoded;
        /** Non-null when the slice overlaps a single fixed column but not fully. */
        public final ColumnMeta partialColumn;
        public final int partialOffsetInColumn;
        public final int partialLength;

        private Result(Map<String, ChangeEvent.ColumnChange> fullyDecoded,
                       ColumnMeta partialColumn, int partialOffsetInColumn, int partialLength) {
            this.fullyDecoded = fullyDecoded;
            this.partialColumn = partialColumn;
            this.partialOffsetInColumn = partialOffsetInColumn;
            this.partialLength = partialLength;
        }

        public boolean isEmpty() {
            return fullyDecoded == null && partialColumn == null;
        }
    }

    private static final Result EMPTY = new Result(null, null, 0, 0);

    public static Result analyze(TableMeta meta, int offsetInRow, byte[] oldBytes, byte[] newBytes) {
        if (oldBytes == null || newBytes == null) return EMPTY;
        if (oldBytes.length != newBytes.length) {
            LOG.debug("MODIFY_ROW old/new length mismatch ({}/{}) at offset {} table {}",
                    oldBytes.length, newBytes.length, offsetInRow, meta.fullName());
            return EMPTY;
        }
        if (offsetInRow < 4) return EMPTY;

        ColumnMeta col = meta.findFixedColumnByRowOffset(offsetInRow);
        if (col == null) return EMPTY;

        int fixedAreaOff = offsetInRow - 4;
        int offsetInCol  = fixedAreaOff - col.getFixedOffset();
        int colLength    = col.getFixedLength();
        int sliceLen     = oldBytes.length;

        boolean fitsInColumn = (offsetInCol >= 0) && (offsetInCol + sliceLen <= colLength);
        if (!fitsInColumn) {
            // Slice crosses multiple columns; cannot attribute to a single one.
            return EMPTY;
        }

        boolean fullColumn = (offsetInCol == 0) && (sliceLen == colLength);
        if (fullColumn && col.isSupported()) {
            try {
                Object before = TypeCodec.decode(col, oldBytes, 0, sliceLen);
                Object after  = TypeCodec.decode(col, newBytes, 0, sliceLen);
                Map<String, ChangeEvent.ColumnChange> out = new LinkedHashMap<>();
                out.put(col.getName(), new ChangeEvent.ColumnChange(before, after));
                return new Result(out, null, 0, 0);
            } catch (Exception ex) {
                LOG.warn("Decode MODIFY_ROW column {} of {} failed: {}",
                        col.getName(), meta.fullName(), ex.toString());
                return new Result(null, col, offsetInCol, sliceLen);
            }
        }
        // Partial overlap (or unsupported codec): expose column attribution only.
        return new Result(null, col, offsetInCol, sliceLen);
    }
}
