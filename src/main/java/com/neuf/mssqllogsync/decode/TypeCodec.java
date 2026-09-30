package com.neuf.mssqllogsync.decode;

import com.neuf.mssqllogsync.meta.ColumnMeta;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Locale;

/**
 * Decodes a single column value from its raw bytes following the SQL Server
 * on-disk row format. v1 supports the type set documented in MetaLoader.
 *
 * <p>Char/varchar use ISO-8859-1 as a fallback because the code page is not
 * available at runtime without extra catalog joins; use n(var)char if you
 * need full Unicode support.
 */
public final class TypeCodec {

    /** Best-effort default for non-Unicode strings; users with non-Latin1 data should prefer nvarchar. */
    private static final Charset DEFAULT_CHAR_SET = Charset.forName("ISO-8859-1");
    private static final Charset NCHAR_SET = StandardCharsets.UTF_16LE;

    private TypeCodec() {}

    /**
     * Decode a column whose bytes occupy {@code buf[off, off+len)}.
     *
     * <p>Contract: unsupported columns must be handled by the caller with the unified
     * {@code <skip:reason>} placeholder (RowDecoder / JdbcValueNormalizer) — never here.
     * Reaching this method with an unsupported column is a wiring bug and fails fast
     * rather than silently emitting a second, inconsistent placeholder dialect.
     */
    public static Object decode(ColumnMeta col, byte[] buf, int off, int len) {
        if (!col.isSupported()) {
            throw new IllegalStateException("TypeCodec.decode called for unsupported column "
                    + col.getName() + " (" + col.getUnsupportedReason()
                    + "); callers must emit the <skip:...> placeholder instead");
        }
        if (len == 0 && (col.getTypeName().equals("varchar") || col.getTypeName().equals("nvarchar")
                || col.getTypeName().equals("sysname"))) {
            return ""; // zero-length variable value
        }
        switch (col.getTypeName()) {
            case "bit": {
                int bp = col.getBitPosition();
                if (bp < 0) return (buf[off] & 0x01) != 0; // legacy unpacked metadata
                return ((buf[off] >> bp) & 0x01) != 0;
            }
            case "tinyint":  return buf[off] & 0xFF;
            case "smallint": return (int) (short) HexUtil.readU16LE(buf, off);
            case "int":      return HexUtil.readI32LE(buf, off);
            case "bigint":   return HexUtil.readI64LE(buf, off);
            case "real":     return Float.intBitsToFloat(HexUtil.readI32LE(buf, off));
            case "float":    return Double.longBitsToDouble(HexUtil.readI64LE(buf, off));
            case "smallmoney": return new BigDecimal(HexUtil.readI32LE(buf, off)).movePointLeft(4);
            case "money": {
                long raw = HexUtil.readI64LE(buf, off);
                return new BigDecimal(raw).movePointLeft(4);
            }
            case "smalldatetime": {
                int minutes = HexUtil.readU16LE(buf, off);
                int days    = HexUtil.readU16LE(buf, off + 2);
                LocalDateTime dt = LocalDate.of(1900, 1, 1).plusDays(days)
                        .atStartOfDay().plusMinutes(minutes);
                return dt.toString();
            }
            case "datetime": {
                // Physical row layout: 4-byte ticks of 1/300 s since midnight FIRST,
                // then 4-byte days since 1900-01-01 (both little-endian). Verified
                // against real rows: 5578BB00 A4B40000 -> ticks=12286037 (=11:22:33.456),
                // days=46244. Note: ticks is quantized to 1/300 s, so a value stored
                // as .123 displays as .123333... (the true 1/300-grid value).
                long ticks = ((long) HexUtil.readI32LE(buf, off)) & 0xFFFFFFFFL;
                int days  = HexUtil.readI32LE(buf, off + 4);
                long nanos = ticks * 10_000_000L / 3L;
                LocalDateTime dt = LocalDate.of(1900, 1, 1).plusDays(days)
                        .atStartOfDay().plusNanos(nanos);
                return dt.toString();
            }
            case "date": {
                int days = (buf[off] & 0xFF) | ((buf[off + 1] & 0xFF) << 8) | ((buf[off + 2] & 0xFF) << 16);
                return LocalDate.of(1, 1, 1).plusDays(days).toString();
            }
            case "time": {
                LocalTime t = decodeTimePart(buf, off, len, col.getScale());
                return t.toString();
            }
            case "datetime2": {
                int timeLen = timeLen(col.getScale());
                LocalTime t = decodeTimePart(buf, off, timeLen, col.getScale());
                int dateOff = off + timeLen;
                int days = (buf[dateOff] & 0xFF) | ((buf[dateOff + 1] & 0xFF) << 8) | ((buf[dateOff + 2] & 0xFF) << 16);
                LocalDate d = LocalDate.of(1, 1, 1).plusDays(days);
                return LocalDateTime.of(d, t).toString();
            }
            case "datetimeoffset": {
                int timeLen = timeLen(col.getScale());
                LocalTime t = decodeTimePart(buf, off, timeLen, col.getScale());
                int dateOff = off + timeLen;
                int days = (buf[dateOff] & 0xFF) | ((buf[dateOff + 1] & 0xFF) << 8) | ((buf[dateOff + 2] & 0xFF) << 16);
                LocalDate d = LocalDate.of(1, 1, 1).plusDays(days);
                int offsetMin = (int) (short) HexUtil.readU16LE(buf, dateOff + 3);
                ZoneOffset zo = ZoneOffset.ofTotalSeconds(offsetMin * 60);
                // Stored value is UTC; add offset to express in original zone
                OffsetDateTime utc = LocalDateTime.of(d, t).atOffset(ZoneOffset.UTC);
                return utc.withOffsetSameInstant(zo).toString();
            }
            case "uniqueidentifier": {
                long d1 = ((long) HexUtil.readI32LE(buf, off)) & 0xFFFFFFFFL;
                int  d2 = HexUtil.readU16LE(buf, off + 4);
                int  d3 = HexUtil.readU16LE(buf, off + 6);
                StringBuilder sb = new StringBuilder(36);
                sb.append(String.format(Locale.ROOT, "%08x", d1)).append('-');
                sb.append(String.format(Locale.ROOT, "%04x", d2)).append('-');
                sb.append(String.format(Locale.ROOT, "%04x", d3)).append('-');
                sb.append(String.format(Locale.ROOT, "%02x%02x", buf[off + 8], buf[off + 9])).append('-');
                for (int i = 10; i < 16; i++) sb.append(String.format(Locale.ROOT, "%02x", buf[off + i]));
                return sb.toString();
            }
            case "decimal":
            case "numeric": {
                int sign = buf[off] & 0xFF; // 1 = positive, 0 = negative
                int intBytes = len - 1;
                byte[] beMagnitude = new byte[intBytes];
                for (int i = 0; i < intBytes; i++) beMagnitude[intBytes - 1 - i] = buf[off + 1 + i];
                BigInteger magnitude = new BigInteger(1, beMagnitude);
                BigDecimal value = new BigDecimal(magnitude, col.getScale());
                return sign == 0 ? value.negate() : value;
            }
            case "char":
            case "nchar": {
                Charset cs = col.getTypeName().equals("nchar") ? NCHAR_SET : DEFAULT_CHAR_SET;
                String s = new String(buf, off, len, cs);
                // trailing spaces (or 0x2000 in UTF-16) are padding for fixed CHAR columns
                int end = s.length();
                while (end > 0 && s.charAt(end - 1) == ' ') end--;
                return s.substring(0, end);
            }
            case "binary":
                return "0x" + HexUtil.toHex(buf, off, len);
            case "varchar":
            case "sysname":
                return new String(buf, off, len, DEFAULT_CHAR_SET);
            case "nvarchar":
                return new String(buf, off, len, NCHAR_SET);
            case "varbinary":
                return "0x" + HexUtil.toHex(buf, off, len);
            default:
                return "<no-codec:" + col.getTypeName() + ">";
        }
    }

    private static LocalTime decodeTimePart(byte[] buf, int off, int len, int scale) {
        long ticks = 0L;
        for (int i = 0; i < len; i++) {
            ticks |= ((long) (buf[off + i] & 0xFF)) << (8 * i);
        }
        long multiplier = 1L;
        for (int i = scale; i < 9; i++) multiplier *= 10;
        BigInteger nanosBI = BigInteger.valueOf(ticks).multiply(BigInteger.valueOf(multiplier));
        long nanos = nanosBI.min(BigInteger.valueOf(86_399_999_999_999L)).longValueExact();
        return LocalTime.ofNanoOfDay(nanos);
    }

    private static int timeLen(int scale) {
        if (scale <= 2) return 3;
        if (scale <= 4) return 4;
        return 5;
    }
}
