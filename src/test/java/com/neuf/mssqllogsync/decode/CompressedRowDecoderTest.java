package com.neuf.mssqllogsync.decode;

import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * End-to-end decode of real PAGE/ROW-compressed rows captured from SQL Server 2019.
 * Expected values are the inserted literals.
 */
class CompressedRowDecoderTest {

    private static byte[] tPage() {
        StringBuilder sb = new StringBuilder("2106A2569B81C41EDC8C54BADE68B1CB7CFD7669404A0B010100C900");
        for (int i = 0; i < 200; i++) sb.append("41");
        sb.append("10");
        byte[] out = new byte[sb.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(sb.substring(2 * i, 2 * i + 2), 16);
        }
        return out;
    }

    private static TableMeta table(List<ColumnMeta> columns) {
        return new TableMeta(1L, 2L, 3L, "dbo", "t_page", columns);
    }

    private static ColumnMeta col(int id, String name, String typeName, int systemTypeId,
                                  int maxLength, int precision, int scale,
                                  boolean isFixed, int fixedOffset, int fixedLength,
                                  int varIndex, boolean bit) {
        return new ColumnMeta(id, name, systemTypeId, typeName, maxLength, precision, scale,
                false, isFixed, fixedOffset, fixedLength, varIndex, id - 1,
                true, null, id == 1, bit ? 0 : -1);
    }

    @Test
    void decodesFullCompressedPageRow() {
        TableMeta meta = table(Arrays.asList(
                col(1, "Id", "int", 56, 4, 10, 0, true, 0, 4, -1, false),
                col(2, "Name", "nvarchar", 231, 400, 0, 0, false, -1, -1, 0, false),
                col(3, "Amount", "decimal", 106, 9, 18, 4, true, 4, 9, -1, false),
                col(4, "Price", "money", 60, 8, 19, 4, true, 13, 8, -1, false),
                col(5, "Active", "bit", 104, 1, 1, 0, true, 21, 1, -1, true),
                col(6, "Ts", "datetime2", 42, 8, 27, 7, true, 22, 8, -1, false)
        ));

        Map<String, Object> row = CompressedRowDecoder.decode(meta, tPage());

        assertEquals(1, row.get("Id"));
        assertEquals("A".repeat(200), row.get("Name"));
        assertEquals(new BigDecimal("12345.6789"), row.get("Amount"));
        assertEquals(new BigDecimal("98765.4321"), row.get("Price"));
        assertEquals(Boolean.TRUE, row.get("Active"));
        // TypeCodec renders datetime2 via LocalDateTime.toString() (nano group of 9);
        // identical to the uncompressed path's output for the same timestamp.
        assertEquals("2026-10-16T12:34:56.789012300", row.get("Ts"));
    }

    @Test
    void decodesNullNegativeAndBitColumns() {
        TableMeta intPair = table(Arrays.asList(
                col(1, "Id", "int", 56, 4, 10, 0, true, 0, 4, -1, false),
                col(2, "A", "int", 56, 4, 10, 0, true, 4, 4, -1, false)
        ));
        Map<String, Object> nullRow = CompressedRowDecoder.decode(intPair, hex("010202810D00000060"));
        assertEquals(1, nullRow.get("Id"));
        assertNull(nullRow.get("A"));

        Map<String, Object> negRow = CompressedRowDecoder.decode(intPair, hex("010222817F00000060"));
        assertEquals(-1, negRow.get("A"));

        TableMeta bitPair = table(Arrays.asList(
                col(1, "Id", "int", 56, 4, 10, 0, true, 0, 4, -1, false),
                col(2, "Flag", "bit", 104, 1, 1, 0, true, 4, 1, -1, true)
        ));
        assertEquals(Boolean.FALSE, CompressedRowDecoder.decode(bitPair, hex("010212810D00000060")).get("Flag"));
        assertEquals(Boolean.TRUE, CompressedRowDecoder.decode(bitPair, hex("0102B2810D00000060")).get("Flag"));
    }

    @Test
    void decodesSmalldatetimeVerbatimBytes() {
        TableMeta sdt = table(Arrays.asList(
                col(1, "Id", "int", 56, 4, 10, 0, true, 0, 4, -1, false),
                col(2, "Sdt", "smalldatetime", 58, 4, 16, 0, true, 4, 4, -1, false)
        ));
        // t_sdt: F2 02 E5 B4 -> minutes=754, days=46245 -> 1900-01-01 + 46245d + 754min
        assertEquals("2026-10-16T12:34", CompressedRowDecoder.decode(sdt, hex("01025281F202E5B460")).get("Sdt"));
    }

    @Test
    void rejectsUncompressedRecord() {
        TableMeta meta = table(Arrays.asList(
                col(1, "Id", "int", 56, 4, 10, 0, true, 0, 4, -1, false)));
        assertThrows(IllegalArgumentException.class,
                () -> CompressedRowDecoder.decode(meta, hex("10000C000100000000000000020000")));
    }

    private static byte[] hex(String s) {
        byte[] out = new byte[s.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(s.substring(2 * i, 2 * i + 2), 16);
        }
        return out;
    }
}
