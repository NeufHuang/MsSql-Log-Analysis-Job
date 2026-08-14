package com.neuf.mssqllogsync.decode;

import com.neuf.mssqllogsync.event.ChangeEvent;
import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Decodes a LOP_MODIFY_ROW log record into per-column before/after pairs.
 *
 * <p>LOP_MODIFY_ROW carries:
 * <ul>
 *   <li>{@code Offset in Row}      &mdash; byte offset of the modified slice from the row
 *       start (the 4-byte FixedVar header TagA/TagB/Fsize is included in the offset)</li>
 *   <li>{@code RowLog Contents 0}  &mdash; old bytes of the slice</li>
 *   <li>{@code RowLog Contents 1}  &mdash; new bytes of the slice</li>
 * </ul>
 *
 * <p>SQL Server records only the contiguous bytes that actually change, but the slice
 * routinely spans <b>several</b> fixed-length columns at once (e.g. an UPDATE that
 * touches Amount + IsActive will produce one slice that also bridges the unchanged
 * CreatedAt bytes between them). v2.1 therefore intersects the slice with every
 * fixed column it overlaps and produces:
 *
 * <ul>
 *   <li><b>decoded</b> &mdash; map of columns whose entire range is fully covered by
 *       the slice and whose old/new bytes differ. Each entry holds the decoded
 *       before/after value. Columns whose covered bytes are byte-for-byte identical
 *       are silently skipped (the slice often pads across unchanged neighbours).</li>
 *   <li><b>partials</b> &mdash; list of columns the slice overlaps but does not fully
 *       cover (e.g. only the magnitude bytes of a decimal). Each entry exposes the
 *       column name plus the offset/length of the patch within the column. Full value
 *       reconstruction requires the prior row image (planned for v3).</li>
 * </ul>
 *
 * <p>Bytes of the slice that fall outside the fixed-area (i.e. into NCol / null bitmap
 * / variable area) are intentionally not attributed to a column here &mdash; var-area
 * decoding is a v3 concern. They remain visible in the raw payload as {@code oldHex}
 * / {@code newHex}.
 */
public final class ModifyRowDecoder {

    private static final Logger LOG = LoggerFactory.getLogger(ModifyRowDecoder.class);

    private ModifyRowDecoder() {}

    /** A column overlapped but not fully covered by the slice. */
    public static final class PartialColumn implements Serializable {
        private static final long serialVersionUID = 1L;
        public final String column;
        public final int offsetInColumn;
        public final int length;

        public PartialColumn(String column, int offsetInColumn, int length) {
            this.column = column;
            this.offsetInColumn = offsetInColumn;
            this.length = length;
        }
    }

    /** Outcome of analysing one LOP_MODIFY_ROW slice. */
    public static final class Result {
        /** Columns the slice fully covered and whose codec succeeded; never empty if non-null. */
        public final Map<String, ChangeEvent.ColumnChange> decoded;
        /** Columns the slice partially covered (or fully covered but codec unsupported / failed). */
        public final List<PartialColumn> partials;

        private Result(Map<String, ChangeEvent.ColumnChange> decoded, List<PartialColumn> partials) {
            this.decoded = decoded;
            this.partials = partials;
        }

        public boolean isEmpty() {
            return decoded == null && partials == null;
        }
    }

    private static final Result EMPTY = new Result(null, null);

    public static Result analyze(TableMeta meta, int offsetInRow, byte[] oldBytes, byte[] newBytes) {
        if (oldBytes == null || newBytes == null) return EMPTY;
        if (offsetInRow < 4) return EMPTY;

        // The slice may straddle the fixed area and the variable area. When variable
        // columns change length, oldBytes / newBytes will differ in length too. We only
        // attribute bytes that fall in the fixed area, where layout is stable, and we
        // require old/new to agree on length over that fixed-area window only.
        final int sliceStart      = offsetInRow - 4;       // offset within fixed-area buffer
        final int fixedAreaEnd    = fixedAreaLength(meta);
        final int oldFixedSliceEnd = Math.min(sliceStart + oldBytes.length, fixedAreaEnd);
        final int newFixedSliceEnd = Math.min(sliceStart + newBytes.length, fixedAreaEnd);
        final int sliceEnd         = Math.min(oldFixedSliceEnd, newFixedSliceEnd);
        if (sliceEnd <= sliceStart) {
            // Nothing of the slice lives in the fixed area (pure variable-area update).
            return EMPTY;
        }

        Map<String, ChangeEvent.ColumnChange> decoded = null;
        List<PartialColumn> partials = null;

        for (ColumnMeta col : meta.getColumnsPhysical()) {
            if (!col.isFixed()) continue;
            final int colStart = col.getFixedOffset();
            final int colEnd   = colStart + col.getFixedLength();

            // intersection of [sliceStart, sliceEnd) and [colStart, colEnd)
            final int ovStart = Math.max(sliceStart, colStart);
            final int ovEnd   = Math.min(sliceEnd,   colEnd);
            if (ovStart >= ovEnd) continue;

            final int sliceOff      = ovStart - sliceStart;
            final int ovLen         = ovEnd - ovStart;
            final int offsetInCol   = ovStart - colStart;
            final boolean fullCover = (ovStart == colStart) && (ovEnd == colEnd);

            // Skip columns whose covered bytes did not actually change. The slice often
            // bridges unchanged neighbours between two changed columns.
            if (!bytesDiffer(oldBytes, newBytes, sliceOff, ovLen)) continue;

            if (fullCover && col.isSupported()) {
                try {
                    Object before = TypeCodec.decode(col, oldBytes, sliceOff, ovLen);
                    Object after  = TypeCodec.decode(col, newBytes, sliceOff, ovLen);
                    // Packed bit columns share one byte: an UPDATE of one bit rewrites
                    // the whole byte, so sibling bits would be reported as changed even
                    // when their value is identical. Only report real value changes.
                    if (java.util.Objects.equals(before, after)) continue;
                    if (decoded == null) decoded = new LinkedHashMap<>();
                    decoded.put(col.getName(), new ChangeEvent.ColumnChange(before, after));
                    continue;
                } catch (Exception ex) {
                    LOG.warn("Decode MODIFY_ROW column {} of {} failed; falling back to partial: {}",
                            col.getName(), meta.fullName(), ex.toString());
                    // fall through and record as partial
                }
            }

            if (partials == null) partials = new ArrayList<>();
            partials.add(new PartialColumn(col.getName(), offsetInCol, ovLen));
        }

        if (decoded == null && partials == null) return EMPTY;
        return new Result(decoded, partials);
    }

    /** Length of the fixed-area buffer (sum of fixed-column declared lengths). */
    private static int fixedAreaLength(TableMeta meta) {
        int end = 0;
        for (ColumnMeta c : meta.getColumnsPhysical()) {
            if (!c.isFixed()) continue;
            int e = c.getFixedOffset() + c.getFixedLength();
            if (e > end) end = e;
        }
        return end;
    }

    private static boolean bytesDiffer(byte[] a, byte[] b, int off, int len) {
        for (int i = 0; i < len; i++) {
            if (a[off + i] != b[off + i]) return true;
        }
        return false;
    }
}
