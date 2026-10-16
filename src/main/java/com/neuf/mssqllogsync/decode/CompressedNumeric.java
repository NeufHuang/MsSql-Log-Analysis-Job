package com.neuf.mssqllogsync.decode;

import java.math.BigDecimal;

/**
 * Compressed numeric inflation for SQL Server CD records.
 *
 * <ul>
 *   <li>{@link #inflate}: bias form — the first byte stores {@code (highByte + 0x80)}
 *       truncated to int8, remaining bytes are big-endian. Reconstructs the original
 *       signed 64-bit value. Used for int/bigint/smallint/tinyint/money/smallmoney and
 *       the legacy 8-byte {@code datetime}.</li>
 *   <li>{@link #decimal}: {@code [sign|exp]} byte plus a base-1024 bit stream that packs
 *       three decimal digits per 10 bits. {@code exp = (b0 &amp; 0x7F) - 0x40};
 *       bit7 set means positive (sign inverted).</li>
 * </ul>
 */
public final class CompressedNumeric {

    private CompressedNumeric() {}

    /**
     * Reconstructs the signed 64-bit value from the bias-compressed big-endian form.
     */
    public static long inflate(byte[] b) {
        if (b == null || b.length == 0) {
            return 0L;
        }
        long v = (byte) (b[0] - 0x80); // sign-extended, removes the 0x80 bias
        for (int i = 1; i < b.length; i++) {
            v = (v << 8) | (b[i] & 0xFF);
        }
        return v;
    }

    /**
     * Decodes the compressed decimal/numeric form.
     *
     * <p>The digit stream packs three decimal digits per 10 bits (MSB-first) and may
     * carry more material than the column's precision warrants; the caller supplies
     * the column {@code scale} so exactly {@code exp+1+scale} (exp &gt;= 0) or
     * {@code scale} (exp &lt; 0) significant digits are kept, matching SQL Server's
     * storage semantics.
     */
    public static BigDecimal decimal(byte[] b, int scale) {
        if (b == null || b.length == 0) {
            return BigDecimal.ZERO;
        }
        boolean negative = (b[0] & 0x80) == 0; // sign bit inverted: set = positive
        int exp = (b[0] & 0x7F) - 0x40;

        // Digits start at byte 1 and run for len*8 bits; when the cursor runs past
        // the value it reads zero padding, so append one zero byte.
        byte[] bits = new byte[b.length + 1];
        System.arraycopy(b, 0, bits, 0, b.length); // [exp][digits...][0]
        int bitCount = b.length * 8;
        StringBuilder digits = new StringBuilder(b.length * 3);
        int acc = 0;
        int seen = 0;
        for (int i = 0; i < bitCount; i++) {
            int bit = (bits[1 + (i >>> 3)] >> (7 - (i & 7))) & 1;
            acc = (acc << 1) | bit;
            seen++;
            if (seen == 10 || i == bitCount - 1) {
                digits.append(String.format("%03d", acc & 0x3FF));
                acc = 0;
                seen = 0;
            }
        }

        int want = exp >= 0 ? exp + 1 + scale : scale;
        if (want <= 0) {
            want = 1;
        }
        while (digits.length() < want) {
            digits.append('0');
        }
        String significant = digits.substring(0, want);

        BigDecimal value;
        if (exp >= 0) {
            if (exp + 1 >= significant.length()) {
                value = new BigDecimal(significant);
            } else {
                value = new BigDecimal(significant.substring(0, exp + 1) + "." + significant.substring(exp + 1));
            }
        } else {
            StringBuilder sb = new StringBuilder("0.");
            for (int i = 0; i < -exp - 1; i++) {
                sb.append('0');
            }
            sb.append(significant);
            value = new BigDecimal(sb.toString());
        }
        return negative ? value.negate() : value;
    }
}
