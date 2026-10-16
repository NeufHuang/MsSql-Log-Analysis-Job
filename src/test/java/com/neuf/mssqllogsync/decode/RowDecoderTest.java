package com.neuf.mssqllogsync.decode;

import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RowDecoderTest {

    @Test
    void decodesFixedAndVariableColumns() {
        TableMeta meta = table(List.of(
                fixed(1, "Id", "int", 56, 0, 4),
                var(2, "Name", "nvarchar", 231, 100, 0, true, null)
        ));
        byte[] row = row(new byte[] {42, 0, 0, 0}, 2, new byte[] {0},
                "alice".getBytes(StandardCharsets.UTF_16LE));

        Map<String, Object> decoded = RowDecoder.decode(meta, row);

        assertEquals(42, decoded.get("Id"));
        assertEquals("alice", decoded.get("Name"));
    }

    @Test
    void honorsNullBitmapBeforeDecodingValues() {
        TableMeta meta = table(List.of(
                fixed(1, "Id", "int", 56, 0, 4),
                fixed(2, "Flag", "bit", 104, 4, 1)
        ));
        byte[] row = row(new byte[] {7, 0, 0, 0, 1}, 2, new byte[] {0b0000_0010});

        Map<String, Object> decoded = RowDecoder.decode(meta, row);

        assertEquals(7, decoded.get("Id"));
        assertNull(decoded.get("Flag"));
    }

    @Test
    void unsupportedVariableColumnDoesNotCorruptFollowingVariableColumn() {
        TableMeta meta = table(List.of(
                fixed(1, "Id", "int", 56, 0, 4),
                var(2, "BlobText", "nvarchar", 231, -1, 0, false, "max_or_lob"),
                var(3, "Normal", "nvarchar", 231, 100, 1, true, null)
        ));
        byte[] blob = "ignored".getBytes(StandardCharsets.UTF_16LE);
        byte[] normal = "ok".getBytes(StandardCharsets.UTF_16LE);
        byte[] row = row(new byte[] {9, 0, 0, 0}, 3, new byte[] {0}, blob, normal);

        Map<String, Object> decoded = RowDecoder.decode(meta, row);

        assertEquals("<skip:max_or_lob>", decoded.get("BlobText"));
        assertEquals("ok", decoded.get("Normal"));
    }

    @Test
    void throwsSchemaDriftOnColumnCountMismatch() {
        TableMeta meta = table(List.of(
                fixed(1, "Id", "int", 56, 0, 4),
                var(2, "Name", "nvarchar", 231, 100, 0, true, null)
        ));
        byte[] row = row(new byte[] {42, 0, 0, 0}, 3, new byte[] {0},
                "alice".getBytes(StandardCharsets.UTF_16LE));

        assertThrows(SchemaDriftException.class, () -> RowDecoder.decode(meta, row));
    }

    /**
     * A row written BEFORE ALTER TABLE ADD COLUMN has fewer columns than the
     * current metadata. After a schema refresh the source decodes such a legacy
     * record leniently (present leading columns decoded, missing ones null)
     * instead of throwing SchemaDrift and looping on restart forever.
     */
    @Test
    void toleratesLegacyRowWithFewerColumnsAfterRefresh() {
        TableMeta meta = table(List.of(
                fixed(1, "Id", "int", 56, 0, 4),
                var(2, "Name", "nvarchar", 231, 100, 0, true, null),
                var(3, "Extra", "nvarchar", 231, 80, 1, true, null)
        ));
        // 2-column row (pre-ADD) against 3-column metadata.
        byte[] row = row(new byte[] {42, 0, 0, 0}, 2, new byte[] {0},
                "alice".getBytes(StandardCharsets.UTF_16LE));

        Map<String, Object> decoded = RowDecoder.decodeAllowingTrailingExtraColumns(meta, row);

        assertEquals(42, decoded.get("Id"));
        assertEquals("alice", decoded.get("Name"));
        assertNull(decoded.get("Extra"));

        // Strict decode still fails fast on the mismatch.
        assertThrows(SchemaDriftException.class, () -> RowDecoder.decode(meta, row));
    }

    @Test
    void returnsNullForTruncatedRows() {
        TableMeta meta = table(List.of(fixed(1, "Id", "int", 56, 0, 4)));

        assertNull(RowDecoder.decode(meta, new byte[] {0x10, 0, 8}));
    }

    @Test
    void routesCompressedRecordsToCompressedDecoder() {
        // t_page (PAGE compression) captured from SQL Server 2019: 6 columns,
        // CD record flag TagA bit0 = 1.
        TableMeta meta = table(List.of(
                fixed(1, "Id", "int", 56, 0, 4),
                var(2, "Name", "nvarchar", 231, 400, 0, true, null),
                fixed(3, "Amount", "decimal", 106, 4, 9),
                fixed(4, "Price", "money", 60, 13, 8),
                fixed(5, "Active", "bit", 104, 21, 1),
                fixed(6, "Ts", "datetime2", 42, 22, 8)
        ));
        StringBuilder sb = new StringBuilder("2106A2569B81C41EDC8C54BADE68B1CB7CFD7669404A0B010100C900");
        for (int i = 0; i < 200; i++) sb.append("41");
        sb.append("10");
        byte[] cd = new byte[sb.length() / 2];
        for (int i = 0; i < cd.length; i++) {
            cd[i] = (byte) Integer.parseInt(sb.substring(2 * i, 2 * i + 2), 16);
        }

        Map<String, Object> decoded = RowDecoder.decode(meta, cd);

        assertEquals(1, decoded.get("Id"));
        assertEquals("A".repeat(200), decoded.get("Name"));
        assertEquals(new java.math.BigDecimal("98765.4321"), decoded.get("Price"));
        assertEquals(Boolean.TRUE, decoded.get("Active"));
    }

    private static TableMeta table(List<ColumnMeta> columns) {
        return new TableMeta(1L, 2L, 3L, "dbo", "T", columns);
    }

    private static ColumnMeta fixed(int columnId, String name, String typeName, int systemTypeId,
                                    int fixedOffset, int fixedLength) {
        return new ColumnMeta(columnId, name, systemTypeId, typeName, fixedLength, 0, 0, true,
                true, fixedOffset, fixedLength, -1, columnId - 1, true, null, columnId == 1);
    }

    private static ColumnMeta var(int columnId, String name, String typeName, int systemTypeId,
                                  int maxLength, int varIndex, boolean supported, String unsupportedReason) {
        return new ColumnMeta(columnId, name, systemTypeId, typeName, maxLength, 0, 0, true,
                false, -1, -1, varIndex, columnId - 1, supported, unsupportedReason, false);
    }

    private static byte[] row(byte[] fixed, int ncol, byte[] nullBitmap, byte[]... varValues) {
        int fsize = 4 + fixed.length;
        int varCount = varValues.length;
        int varDataStart = fsize + 2 + nullBitmap.length + (varCount == 0 ? 0 : 2 + 2 * varCount);
        int totalVarLen = Arrays.stream(varValues).mapToInt(v -> v.length).sum();
        byte[] row = new byte[varDataStart + totalVarLen];
        row[0] = (byte) (0x10 | (varCount == 0 ? 0 : 0x20));
        row[2] = (byte) fsize;
        row[3] = (byte) (fsize >>> 8);
        System.arraycopy(fixed, 0, row, 4, fixed.length);
        row[fsize] = (byte) ncol;
        row[fsize + 1] = (byte) (ncol >>> 8);
        System.arraycopy(nullBitmap, 0, row, fsize + 2, nullBitmap.length);
        if (varCount == 0) return row;

        int varCountOff = fsize + 2 + nullBitmap.length;
        row[varCountOff] = (byte) varCount;
        row[varCountOff + 1] = (byte) (varCount >>> 8);
        int pos = varDataStart;
        for (int i = 0; i < varValues.length; i++) {
            pos += varValues[i].length;
            int off = varCountOff + 2 + 2 * i;
            row[off] = (byte) pos;
            row[off + 1] = (byte) (pos >>> 8);
        }
        pos = varDataStart;
        for (byte[] value : varValues) {
            System.arraycopy(value, 0, row, pos, value.length);
            pos += value.length;
        }
        return row;
    }
}
