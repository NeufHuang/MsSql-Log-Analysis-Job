package com.neuf.mssqllogsync.decode;

import com.neuf.mssqllogsync.meta.ColumnMeta;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TypeCodecTest {

    @Test
    void decodesMoneyAsLittleEndianScaledInt64() {
        ColumnMeta col = col("Amount", "money", 60, 8, 19, 4);
        byte[] bytes = le64(9_876_543_210L);

        assertEquals(new BigDecimal("987654.3210"), TypeCodec.decode(col, bytes, 0, bytes.length));
    }

    @Test
    void decodesNegativeMoneyAsLittleEndianScaledInt64() {
        ColumnMeta col = col("Amount", "money", 60, 8, 19, 4);
        byte[] bytes = le64(-12_345L);

        assertEquals(new BigDecimal("-1.2345"), TypeCodec.decode(col, bytes, 0, bytes.length));
    }

    @Test
    void decodesDateTimeWithTimeTicksBeforeDays() {
        ColumnMeta col = col("CreatedAt", "datetime", 61, 8, 23, 3);
        LocalDateTime expected = LocalDateTime.of(2026, 6, 16, 12, 34, 56, 790_000_000);
        // Physical row layout: 4-byte ticks of 1/300 s since midnight FIRST,
        // then 4-byte days since 1900-01-01.
        int ticks = (int) (LocalTime.from(expected).toNanoOfDay() * 300L / 1_000_000_000L);
        int days = (int) (LocalDate.from(expected).toEpochDay() - LocalDate.of(1900, 1, 1).toEpochDay());
        byte[] bytes = concat(le32(ticks), le32(days));

        assertEquals("2026-06-16T12:34:56.790", TypeCodec.decode(col, bytes, 0, bytes.length));
    }

    @Test
    void decodesSmallDateTimeWithMinutesBeforeDays() {
        ColumnMeta col = col("CreatedAt", "smalldatetime", 58, 4, 16, 0);
        int minutes = 12 * 60 + 35;
        int days = (int) (LocalDate.of(2026, 6, 16).toEpochDay() - LocalDate.of(1900, 1, 1).toEpochDay());
        byte[] bytes = concat(le16(minutes), le16(days));

        assertEquals("2026-06-16T12:35", TypeCodec.decode(col, bytes, 0, bytes.length));
    }

    @Test
    void decodesBasicNumericAndBinaryTypes() {
        assertEquals(127, TypeCodec.decode(col("Tiny", "tinyint", 48, 1, 3, 0), new byte[] {0x7F}, 0, 1));
        assertEquals(-1234, TypeCodec.decode(col("Small", "smallint", 52, 2, 5, 0), le16(-1234), 0, 2));
        assertEquals(123456789, TypeCodec.decode(col("Int", "int", 56, 4, 10, 0), le32(123456789), 0, 4));
        assertEquals("0x0102FF", TypeCodec.decode(col("Bin", "varbinary", 165, 3, 0, 0), new byte[] {0x01, 0x02, (byte) 0xFF}, 0, 3));
    }

    @Test
    void decodesDecimalAndUnicodeStrings() {
        ColumnMeta amount = col("Amount", "decimal", 106, 9, 19, 4);
        byte[] decimal = new byte[] {1, (byte) 0xEA, 0x16, (byte) 0xB0, 0x4C, 0x02, 0, 0, 0};
        assertEquals(new BigDecimal("987654.3210"), TypeCodec.decode(amount, decimal, 0, decimal.length));

        byte[] nvarchar = "你好".getBytes(java.nio.charset.StandardCharsets.UTF_16LE);
        assertEquals("你好", TypeCodec.decode(col("Name", "nvarchar", 231, 100, 0, 0), nvarchar, 0, nvarchar.length));
    }

    private static ColumnMeta col(String name, String type, int systemTypeId, int maxLength, int precision, int scale) {
        return new ColumnMeta(1, name, systemTypeId, type, maxLength, precision, scale, true,
                false, -1, -1, 0, 0, true, null, false);
    }

    private static byte[] le16(int value) {
        return new byte[] {(byte) value, (byte) (value >>> 8)};
    }

    private static byte[] le32(int value) {
        return new byte[] {(byte) value, (byte) (value >>> 8), (byte) (value >>> 16), (byte) (value >>> 24)};
    }

    private static byte[] le64(long value) {
        return new byte[] {
                (byte) value, (byte) (value >>> 8), (byte) (value >>> 16), (byte) (value >>> 24),
                (byte) (value >>> 32), (byte) (value >>> 40), (byte) (value >>> 48), (byte) (value >>> 56)
        };
    }

    private static byte[] concat(byte[] a, byte[] b) {
        byte[] out = new byte[a.length + b.length];
        System.arraycopy(a, 0, out, 0, a.length);
        System.arraycopy(b, 0, out, a.length, b.length);
        return out;
    }

    @Test
    void unsupportedColumnFailsFastInsteadOfSecondPlaceholderDialect() {
        // Unified output contract: callers (RowDecoder / JdbcValueNormalizer) emit the
        // single <skip:reason> placeholder. TypeCodec must never mint "<unsupported:...>".
        ColumnMeta col = new ColumnMeta(3, "Blob", 241, "xml", -1, 0, 0, true,
                false, -1, -1, 0, 2, false, "max_or_lob", false);
        IllegalStateException thrown = org.junit.jupiter.api.Assertions.assertThrows(
                IllegalStateException.class,
                () -> TypeCodec.decode(col, new byte[]{1}, 0, 1));
        org.junit.jupiter.api.Assertions.assertTrue(
                thrown.getMessage().contains("<skip:"), thrown.getMessage());
    }
}
