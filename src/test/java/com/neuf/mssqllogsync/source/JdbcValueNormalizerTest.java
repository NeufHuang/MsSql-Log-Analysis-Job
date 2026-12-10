package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.meta.ColumnMeta;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Enrichment (JDBC) values must serialize identically to the direct log decoder
 * (TypeCodec) so a column has one representation regardless of op path.
 */
class JdbcValueNormalizerTest {

    private static ColumnMeta col(String typeName, int systemTypeId, int scale, boolean supported, String reason) {
        return new ColumnMeta(1, "C", systemTypeId, typeName, 100, 0, scale, true,
                true, 0, 0, -1, 0, supported, reason, false);
    }

    @Test
    void binaryMatchesDirectDecode() {
        byte[] raw = {0x01, 0x02, (byte) 0xFF};
        // TypeCodec produces "0x0102FF".
        assertEquals("0x0102FF", JdbcValueNormalizer.normalize(col("varbinary", 165, 0, true, null), raw));
    }

    @Test
    void datetime2MatchesDirectIsoString() {
        LocalDateTime dt = LocalDateTime.of(2026, 6, 16, 12, 34, 56, 790_000_000);
        // TypeCodec produces "2026-06-16T12:34:56.790" (via LocalDateTime.toString).
        assertEquals("2026-06-16T12:34:56.790",
                JdbcValueNormalizer.normalize(col("datetime2", 42, 7, true, null), dt));
        assertEquals("2026-06-16T12:34:56.790",
                JdbcValueNormalizer.normalize(col("datetime2", 42, 7, true, null),
                        Timestamp.valueOf(dt)));
    }

    @Test
    void dateAndTimeMatchDirectDecode() {
        assertEquals("2026-06-16",
                JdbcValueNormalizer.normalize(col("date", 40, 0, true, null), LocalDate.of(2026, 6, 16)));
        assertEquals("12:34:56.123456700",
                JdbcValueNormalizer.normalize(col("time", 41, 7, true, null),
                        java.time.LocalTime.of(12, 34, 56, 123456700)));
    }

    @Test
    void datetimeoffsetKeepsOffset() {
        OffsetDateTime odt = OffsetDateTime.of(2026, 6, 16, 12, 34, 56, 123456700, ZoneOffset.ofHours(8));
        // TypeCodec emits OffsetDateTime.toString() = "...+08:00".
        assertEquals("2026-06-16T12:34:56.123456700+08:00",
                JdbcValueNormalizer.normalize(col("datetimeoffset", 43, 7, true, null), odt));
    }

    @Test
    void uniqueidentifierLowercase() {
        UUID u = UUID.fromString("6F9619FF-8B86-D011-B42D-00C04FC964FF");
        assertEquals("6f9619ff-8b86-d011-b42d-00c04fc964ff",
                JdbcValueNormalizer.normalize(col("uniqueidentifier", 36, 0, true, null), u));
    }

    @Test
    void ncharTrimsTrailingPadding() {
        String padded = "中文  ";
        assertEquals("中文", JdbcValueNormalizer.normalize(col("nchar", 239, 0, true, null), padded));
    }

    @Test
    void unsupportedColumnBecomesSkipPlaceholder() {
        assertEquals("<skip:max_or_lob>",
                JdbcValueNormalizer.normalize(col("nvarchar", 231, 0, false, "max_or_lob"), "real-lob-value"));
    }

    @Test
    void numericPassesThroughAsIs() {
        BigDecimal d = new BigDecimal("987654.3210");
        assertEquals(d, JdbcValueNormalizer.normalize(col("decimal", 106, 4, true, null), d));
        assertEquals(42, JdbcValueNormalizer.normalize(col("int", 56, 0, true, null), 42));
    }

    @Test
    void nullStaysNull() {
        assertNull(JdbcValueNormalizer.normalize(col("int", 56, 0, true, null), null));
    }

    @Test
    void utf8CharPreserved() {
        assertEquals("你好", JdbcValueNormalizer.normalize(
                col("nvarchar", 231, 0, true, null), "你好"));
    }

    @Test
    void datetimeoffsetKeepsOriginalOffsetFromDriverType() {
        // mssql-jdbc 12.x returns microsoft.sql.DateTimeOffset; the normalizer must keep
        // the ORIGINAL offset to match direct decode (TypeCodec) wire shape. The exact
        // wall-clock instant depends on the JVM timezone inside valueOf, so assert the
        // full driver-native expression and the offset suffix instead.
        microsoft.sql.DateTimeOffset dto = microsoft.sql.DateTimeOffset.valueOf(
                java.sql.Timestamp.valueOf("2026-08-13 09:00:00"), 330); // +05:30
        Object out = JdbcValueNormalizer.normalize(col("datetimeoffset", 43, 7, true, null), dto);
        assertEquals(dto.getOffsetDateTime().toString(), out.toString());
        assertTrue(out.toString().endsWith("+05:30"));
    }

    @Test
    void unsupportedColumnIsPlaceholderEvenWhenJdbcValueIsNull() {
        // dbo.cs1 row 2: no sparse column set, so SELECT cs returns NULL. The log decoder
        // reports <skip:column_set> for the same row; snapshot must agree, otherwise the
        // two paths disagree on identical data. Verified against SQL Server 2019.
        ColumnMeta cs = col("xml", 241, 0, false, "column_set");
        assertEquals("<skip:column_set>", JdbcValueNormalizer.normalize(cs, null));
    }

    @Test
    void unsupportedColumnIsPlaceholderWhenJdbcValuePresent() {
        ColumnMeta cs = col("xml", 241, 0, false, "column_set");
        assertEquals("<skip:column_set>", JdbcValueNormalizer.normalize(cs, "<s_int>7</s_int>"));
    }
}
