package com.neuf.mssqllogsync.decode;

import java.util.ArrayList;
import java.util.List;

/**
 * Walks the CD (compressed) record layout of SQL Server 2019 ROW/PAGE compressed rows.
 *
 * <p>Layout:
 * <pre>
 *   [TagA(1)][TagB(1)] [CD array ceil(N/2)] [inline data] [bit area] [long region] [tail bytes]
 * </pre>
 * The CD array holds one 4-bit nibble per column (0=NULL, 1..9=inline value of
 * nibble-1 bytes, 0xA=long column, 0xB=bit-with-value-1, 0xC=one inline byte).
 * Trailing bytes after the pointer walk are never interpreted.
 */
public final class CdRecordParser {

    public enum Kind { NULL, BIT_TRUE, ZERO, INLINE, LONG }

    /** One column's structural descriptor (type semantics are applied by the caller). */
    public static final class CdColumn {
        private final int index;
        private final int nibble;
        private final Kind kind;
        private final int offset;  // byte offset in the record (inline columns)
        private final int length;  // value length in bytes (inline columns)

        CdColumn(int index, int nibble, Kind kind, int offset, int length) {
            this.index = index;
            this.nibble = nibble;
            this.kind = kind;
            this.offset = offset;
            this.length = length;
        }

        public int index() { return index; }
        public int nibble() { return nibble; }
        public Kind kind() { return kind; }
        public boolean isNull() { return kind == Kind.NULL; }
        public boolean bitTrue() { return kind == Kind.BIT_TRUE; }
        /** nibble 1: zero-length inline value (numeric 0 / empty string / bit 0). */
        public boolean zeroValue() { return kind == Kind.ZERO; }
        public boolean inline() { return kind == Kind.INLINE; }
        public boolean longColumn() { return kind == Kind.LONG; }
        public int offset() { return offset; }
        public int length() { return length; }
    }

    /** Parsed record: per-column descriptors plus the long-column region. */
    public static final class CdRecord {
        public final List<CdColumn> columns;
        public final int longCount;
        public final int longDataStart;
        private final byte[] row;
        private final List<Integer> longEnds;

        CdRecord(byte[] row, List<CdColumn> columns, int longCount, int longDataStart,
                 List<Integer> longEnds) {
            this.row = row;
            this.columns = columns;
            this.longCount = longCount;
            this.longDataStart = longDataStart;
            this.longEnds = longEnds;
        }

        /** End offset of long column {@code i} relative to {@link #longDataStart}. */
        public int longEnd(int i) {
            return longEnds.get(i);
        }

        /** Byte slice of long column {@code i} (start = previous column's end offset). */
        public byte[] longData(int i) {
            int start = i == 0 ? 0 : longEnds.get(i - 1);
            int end = longEnds.get(i);
            if (start < 0 || end < start || longDataStart + end > row.length) {
                throw new IllegalArgumentException("long column " + i + " out of record bounds");
            }
            byte[] out = new byte[end - start];
            System.arraycopy(row, longDataStart + start, out, 0, end - start);
            return out;
        }
    }

    private CdRecordParser() {}

    public static CdRecord parse(byte[] row) {
        if (row == null || row.length < 4) {
            throw new IllegalArgumentException("cd record too short");
        }
        if ((row[0] & 0x01) == 0) {
            throw new IllegalArgumentException("not a compressed (CD) record: TagA bit0 clear");
        }
        int tagB = row[1] & 0xFF;
        int count;
        int cdStart;
        if ((tagB & 0x80) != 0) {
            if (row.length < 3) {
                throw new IllegalArgumentException("cd record truncated before 15-bit column count");
            }
            count = (row[2] & 0xFF) | ((tagB & 0x7F) << 8);
            cdStart = 3;
        } else {
            count = tagB;
            cdStart = 2;
        }

        int cdLen = (count - 1) / 30 + (count & 1) + (count >> 1);
        int inlineStart = cdStart + cdLen;
        if (inlineStart > row.length) {
            throw new IllegalArgumentException("cd array exceeds record length");
        }

        List<CdColumn> columns = new ArrayList<>(count);
        int cursor = inlineStart;
        for (int i = 0; i < count; i++) {
            byte cdByte = row[cdStart + (i >> 1)];
            int nibble = ((i & 1) == 0) ? (cdByte & 0x0F) : ((cdByte >> 4) & 0x0F);
            Kind kind;
            int offset = -1;
            int length = 0;
            switch (nibble) {
                case 0x0:
                    kind = Kind.NULL;
                    break;
                case 0xA:
                    kind = Kind.LONG;
                    break;
                case 0xB:
                    kind = Kind.BIT_TRUE;
                    break;
                case 0x1:
                    kind = Kind.ZERO; // zero-length inline: numeric 0 / empty string / bit 0
                    offset = cursor;
                    length = 0;
                    break;
                default: // 0x2..0x9, 0xC
                    kind = Kind.INLINE;
                    offset = cursor;
                    length = nibble - 1;
                    cursor += nibble - 1;
                    break;
            }
            columns.add(new CdColumn(i, nibble, kind, offset, length));
        }

        // Long region: present when TagA bit5 is set. Per-column end offsets live at
        // header+3+2i (the start of column i is the previous column's end).
        int longCount = 0;
        int longDataStart = -1;
        List<Integer> longEnds = new ArrayList<>();
        if ((row[0] & 0x20) != 0) {
            if (cursor >= row.length || (row[cursor] & 0x01) == 0) {
                throw new IllegalArgumentException("invalid long region header at " + cursor);
            }
            longCount = (row[cursor + 1] & 0xFF) | ((row[cursor + 2] & 0xFF) << 8);
            longDataStart = cursor + 2 * longCount + (longCount - 1) / 30 + 3;
            if (longDataStart > row.length) {
                throw new IllegalArgumentException("long region exceeds record length");
            }
            for (int i = 0; i < longCount; i++) {
                int p = cursor + 3 + 2 * i;
                int end = (row[p] & 0xFF) | ((row[p + 1] & 0xFF) << 8);
                longEnds.add(end & 0x7FFF); // bit15 = complex/overflow marker
            }
        }
        return new CdRecord(row, columns, longCount, longDataStart, longEnds);
    }
}
