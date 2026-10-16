package com.neuf.mssqllogsync.decode;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Compressed numeric inflate (money/datetime family) and decimal digit stream.
 * Fixtures: SQL Server 2019.
 */
class CompressedNumericTest {

    @Test
    void inflatesPositiveIntegers() {
        assertEquals(1L, CompressedNumeric.inflate(hex("81")));
        assertEquals(255L, CompressedNumeric.inflate(hex("80FF")));
        assertEquals(65536L, CompressedNumeric.inflate(hex("810000")));
        assertEquals(2147483647L, CompressedNumeric.inflate(hex("FFFFFFFF")));
    }

    @Test
    void inflatesNegativeIntegers() {
        assertEquals(-1L, CompressedNumeric.inflate(hex("7F")));
        assertEquals(-2147483648L, CompressedNumeric.inflate(hex("00000000")));
    }

    @Test
    void inflatesMoneyValue() {
        assertEquals(987654321L, CompressedNumeric.inflate(hex("BADE68B1")));
        assertEquals(-987654321L, CompressedNumeric.inflate(hex("4521974F")));
    }

    @Test
    void inflatesLegacyDatetimeParts() {
        // t_dt20 datetime: 80 B4 E5 00 CF 5A 2D -> days=46309, ticks(1/300s)=13589037
        long v = CompressedNumeric.inflate(hex("80B4E500CF5A2D"));
        assertEquals(46309L, v >> 32);
        assertEquals(13589037L, v & 0xFFFFFFFFL);
    }

    @Test
    void decodesPositiveDecimal() {
        assertEquals(0, CompressedNumeric.decimal(hex("C41EDC8C54"), 4).compareTo(new BigDecimal("12345.6789")));
    }

    @Test
    void decodesNegativeDecimal() {
        assertEquals(0, CompressedNumeric.decimal(hex("441EDC8C54"), 4).compareTo(new BigDecimal("-12345.6789")));
    }

    @Test
    void decodesSmallScaleDecimal() {
        // 0.0001: exp field 0x3C -> exp=-4, digit byte 0x19 -> 8-bit final group
        assertEquals(0, CompressedNumeric.decimal(hex("BC19"), 4).compareTo(new BigDecimal("0.0001")));
    }

    @Test
    void decodesMaxDecimalWithLongDigitStream() {
        // 99999999999999.9999: CD (sign|exp)=0xCD -> exp=13, eight base-1024 digit bytes
        assertEquals(0, CompressedNumeric.decimal(hex("CDF9FE7F9FE7F9FE7F"), 4)
                .compareTo(new BigDecimal("99999999999999.9999")));
    }

    @Test
    void decimalRejectsEmpty() {
        assertEquals(BigDecimal.ZERO, CompressedNumeric.decimal(new byte[0], 4));
    }

    private static byte[] hex(String s) {
        byte[] out = new byte[s.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(s.substring(2 * i, 2 * i + 2), 16);
        }
        return out;
    }
}
