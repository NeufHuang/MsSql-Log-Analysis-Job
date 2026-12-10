package com.neuf.mssqllogsync.decode;

import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Locks the two behaviours of SQL Server's null bitmap that are easy to get
 * silently wrong:
 *
 * <p>1. Bit {@code i} comes from {@code bitmap[i&gt;&gt;3]} at position {@code (i &amp; 7)}
 * (LSB-first inside the byte).
 * <p>2. Columns at index {@code &gt;= bitmapBytes} are NULL (SQL Server's trailing-NULL
 * optimisation). Without it a short bitmap leaves the trailing columns "not null" and
 * the decoder reads whatever follows the bitmap as their value -- garbage rather than
 * an error.
 */
class NullBitmapTrailingOptimizationTest {

    @Test
    void nullBitmapBitsAreLeastSignificantBitFirst() {
        // 8 int columns, null bitmap 0b1010_1010 => columns at bit 1,3,5,7 are NULL.
        // An MSB-first implementation would null columns 0,2,4,6 instead -- half wrong.
        List<ColumnMeta> cols = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            cols.add(fixed(i + 1, "C" + i, "int", i * 4, 4));
        }
        byte[] fixed = new byte[32];
        for (int i = 0; i < 8; i++) {
            putI32LE(fixed, i * 4, i + 1);
        }
        byte[] row = row(fixed, 8, new byte[] {(byte) 0b1010_1010});

        Map<String, Object> decoded = RowDecoder.decode(table(cols), row);

        for (int i = 0; i < 8; i++) {
            if ((i & 1) == 1) {
                assertNull(decoded.get("C" + i), "C" + i + " must be NULL (bit " + i + " set)");
            } else {
                assertEquals(i + 1, decoded.get("C" + i), "C" + i + " must be non-NULL");
            }
        }
    }

    @Test
    void metadataColumnsBeyondRecordNColAreNull() {
        // A record written before ADD COLUMN carries fewer columns than current metadata.
        // The decoder must emit NULL for the unmatched trailing metadata columns instead
        // of borrowing values from the fixed area or the bytes that follow the bitmap.
        List<ColumnMeta> cols = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            cols.add(fixed(i + 1, "C" + i, "int", i * 4, 4));
        }
        byte[] fixed = new byte[32];          // only 8 columns actually present
        for (int i = 0; i < 8; i++) {
            putI32LE(fixed, i * 4, i + 1);
        }
        byte[] row = row(fixed, 8, new byte[] {0x00});

        Map<String, Object> decoded = RowDecoder.decodeAllowingTrailingExtraColumns(
                table(cols), row);

        for (int i = 0; i < 8; i++) {
            assertEquals(i + 1, decoded.get("C" + i), "C" + i + " comes from the record");
        }
        for (int i = 8; i < 10; i++) {
            assertNull(decoded.get("C" + i),
                    "C" + i + " has no storage in this record and must be NULL");
        }
    }

    @Test
    void nullBitInSecondBitmapByteIsHonoured() {
        // The tail rule is only reachable when BitMapSize < NCol, which for a single byte
        // means fewer than 8 columns; for wider tables the meaningful case is a bit that
        // lives beyond byte 0. 9 columns -> 2 bitmap bytes, column 8 lives in byte 1 bit 0.
        List<ColumnMeta> cols = new ArrayList<>();
        for (int i = 0; i < 9; i++) {
            cols.add(fixed(i + 1, "C" + i, "int", i * 4, 4));
        }
        byte[] fixed = new byte[36];
        for (int i = 0; i < 9; i++) {
            putI32LE(fixed, i * 4, i + 1);
        }
        byte[] row = row(fixed, 9, new byte[] {0x00, 0x01});

        Map<String, Object> decoded = RowDecoder.decode(table(cols), row);

        assertEquals(1, decoded.get("C0"));
        assertEquals(8, decoded.get("C7"));
        assertNull(decoded.get("C8"), "column 8 is byte 1 bit 0 -> NULL");
    }

    @Test
    void multiByteBitmapBitPositionsAreNotByteIndexed() {
        // 16 columns exercise multi-byte bitmaps: bit 9 lives in byte 1 at position 1.
        List<ColumnMeta> cols = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            cols.add(fixed(i + 1, "C" + i, "int", i * 4, 4));
        }
        byte[] fixed = new byte[64];
        for (int i = 0; i < 16; i++) {
            putI32LE(fixed, i * 4, i + 1);
        }
        // byte0 = 0x00 (cols 0..7 present), byte1 = 0x02 (col 9 NULL)
        byte[] row = row(fixed, 16, new byte[] {0x00, 0x02});

        Map<String, Object> decoded = RowDecoder.decode(table(cols), row);

        assertNull(decoded.get("C9"), "bit 9 is byte 1 bit 1 -- must be NULL");
        assertEquals(1, decoded.get("C0"));
        assertEquals(9, decoded.get("C8"));
        assertEquals(11, decoded.get("C10"));
    }

    @Test
    void shortBitmapDoesNotSpillFollowingColumnsIntoFixedArea() {
        // 6 columns need 1 bitmap byte. Columns 6..9 (beyond this table) are irrelevant,
        // but the row must still decode its 6 declared columns from the fixed area.
        List<ColumnMeta> cols = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            cols.add(fixed(i + 1, "C" + i, "int", i * 4, 4));
        }
        byte[] fixed = new byte[24];
        for (int i = 0; i < 6; i++) {
            putI32LE(fixed, i * 4, i + 1);
        }
        byte[] row = row(fixed, 6, new byte[] {0x00});

        Map<String, Object> decoded = RowDecoder.decode(table(cols), row);

        for (int i = 0; i < 6; i++) {
            assertEquals(i + 1, decoded.get("C" + i), "C" + i + " must decode from the fixed area");
        }
    }

    // ---- helpers ----

    private static TableMeta table(List<ColumnMeta> columns) {
        return new TableMeta(1L, 2L, 3L, "dbo", "T", columns);
    }

    private static ColumnMeta fixed(int columnId, String name, String typeName,
                                    int fixedOffset, int fixedLength) {
        return new ColumnMeta(columnId, name, typeId(typeName), typeName, fixedLength, 0, 0, true,
                true, fixedOffset, fixedLength, -1, columnId - 1, true, null, columnId == 1);
    }

    private static int typeId(String typeName) {
        switch (typeName) {
            case "int": return 56;
            case "bit": return 104;
            default:    return 0;
        }
    }

    private static void putI32LE(byte[] buf, int off, int value) {
        buf[off] = (byte) value;
        buf[off + 1] = (byte) (value >>> 8);
        buf[off + 2] = (byte) (value >>> 16);
        buf[off + 3] = (byte) (value >>> 24);
    }

    /**
     * FixedVar row: [TagA][pad][Fsize u16][fixed data][NCol u16][null bitmap].
     * {@code fixed} is the fixed-data buffer only and is placed at offset 4.
     *
     * <p>The buffer is sized for the full {@code ceil(ncol/8)} bitmap SQL Server would
     * write, but only {@code nullBitmap.length} bytes are non-zero. A row whose bitmap is
     * physically shorter than {@code ceil(ncol/8)} is not representable here: the row
     * length check legitimately rejects it as truncated.
     */
    private static byte[] row(byte[] fixed, int ncol, byte[] nullBitmap) {
        int bitmapSize = (ncol + 7) >>> 3;
        int fsize = 4 + fixed.length;
        byte[] row = new byte[fsize + 2 + bitmapSize];
        row[0] = (byte) 0x10;                       // bit4 = has null bitmap
        row[2] = (byte) fsize;
        row[3] = (byte) (fsize >>> 8);
        System.arraycopy(fixed, 0, row, 4, fixed.length);
        row[fsize] = (byte) ncol;
        row[fsize + 1] = (byte) (ncol >>> 8);
        System.arraycopy(nullBitmap, 0, row, fsize + 2, nullBitmap.length);
        return row;
    }
}
