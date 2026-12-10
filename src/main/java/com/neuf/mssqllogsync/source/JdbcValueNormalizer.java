package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.decode.HexUtil;
import com.neuf.mssqllogsync.meta.ColumnMeta;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.util.UUID;

/**
 * Normalizes JDBC values fetched by {@link JdbcRowFetcher} (enrichment path) into the
 * same wire format the direct log decoder ({@code TypeCodec}) produces.
 *
 * <p>Without this, direct INSERT/DELETE events (decoded from log bytes) and enriched
 * UPDATE events (fetched via JDBC {@code ResultSet.getObject}) serialize the same column
 * differently — e.g. binary as {@code 0x0102FF} vs base64, datetime2 as an ISO string vs
 * a raw {@code Timestamp} (epoch number). Consumers then see two shapes for one column,
 * breaking reconciliation and downstream schema. This class makes enrichment agree with
 * direct decode (the primary path), so a given column has exactly one representation.
 */
final class JdbcValueNormalizer {

    private JdbcValueNormalizer() {}

    /**
     * @param col  target column metadata
     * @param jdbc raw value from {@code ResultSet.getObject}
     * @return value shaped like {@code TypeCodec.decode(...)} for the same column
     */
    static Object normalize(ColumnMeta col, Object jdbc) {
        // Unsupported columns are placeholders regardless of the JDBC value, so this must
        // be checked BEFORE the null short-circuit. A COLUMN_SET is NULL for rows where no
        // sparse column is set; returning null there while the log decoder returns
        // <skip:column_set> would make snapshot and streaming disagree on the same row.
        if (!col.isSupported()) {
            // Match direct decode: unsupported columns are placeholders, never real values.
            return "<skip:" + col.getUnsupportedReason() + ">";
        }
        if (jdbc == null) return null;
        switch (col.getTypeName()) {
            case "binary":
            case "varbinary":
                return "0x" + HexUtil.toHex(toBytes(jdbc));
            case "char":
            case "nchar":
            case "varchar":
            case "nvarchar":
            case "sysname":
                return trimPadding(jdbc.toString());
            case "bit":
                return toBoolean(jdbc);
            case "tinyint":
            case "smallint":
            case "int":
            case "bigint":
            case "smallmoney":
            case "money":
            case "decimal":
            case "numeric":
            case "real":
            case "float":
                return jdbc; // numeric JDBC types already serialize as-is (BigDecimal/int/double)
            case "date":
                return toLocalDate(jdbc).toString();
            case "time":
                return toLocalTime(jdbc).toString();
            case "smalldatetime":
            case "datetime":
            case "datetime2":
                return toLocalDateTime(jdbc).toString();
            case "datetimeoffset":
                return toOffsetDateTime(jdbc).toString();
            case "uniqueidentifier":
                return toUuid(jdbc).toString();
            default:
                // Unknown/edge types: fall back to the JDBC value (best-effort), matching
                // TypeCodec's "<no-codec:...>" absence is not required here — keep raw.
                return jdbc;
        }
    }

    private static byte[] toBytes(Object jdbc) {
        if (jdbc instanceof byte[]) return (byte[]) jdbc;
        return jdbc.toString().getBytes(java.nio.charset.StandardCharsets.ISO_8859_1);
    }

    private static boolean toBoolean(Object jdbc) {
        if (jdbc instanceof Boolean) return (Boolean) jdbc;
        if (jdbc instanceof Number) return ((Number) jdbc).intValue() != 0;
        return Boolean.parseBoolean(jdbc.toString());
    }

    private static LocalDate toLocalDate(Object jdbc) {
        if (jdbc instanceof LocalDate) return (LocalDate) jdbc;
        if (jdbc instanceof java.sql.Date) return ((java.sql.Date) jdbc).toLocalDate();
        if (jdbc instanceof java.util.Date) {
            return ((java.util.Date) jdbc).toInstant().atZone(ZoneOffset.UTC).toLocalDate();
        }
        return LocalDate.parse(jdbc.toString());
    }

    private static LocalTime toLocalTime(Object jdbc) {
        if (jdbc instanceof LocalTime) return (LocalTime) jdbc;
        if (jdbc instanceof java.sql.Time) return ((java.sql.Time) jdbc).toLocalTime();
        return LocalTime.parse(jdbc.toString());
    }

    private static LocalDateTime toLocalDateTime(Object jdbc) {
        if (jdbc instanceof LocalDateTime) return (LocalDateTime) jdbc;
        if (jdbc instanceof OffsetDateTime) return ((OffsetDateTime) jdbc).toLocalDateTime();
        if (jdbc instanceof Timestamp) return ((Timestamp) jdbc).toLocalDateTime();
        if (jdbc instanceof java.sql.Date) return ((java.sql.Date) jdbc).toLocalDate().atStartOfDay();
        return LocalDateTime.parse(jdbc.toString());
    }

    private static OffsetDateTime toOffsetDateTime(Object jdbc) {
        if (jdbc instanceof OffsetDateTime) return (OffsetDateTime) jdbc;
        if (jdbc instanceof microsoft.sql.DateTimeOffset) {
            // mssql-jdbc 12.x returns microsoft.sql.DateTimeOffset for datetimeoffset
            // columns: it carries the ORIGINAL offset (unlike the legacy Timestamp path,
            // which is UTC-normalized and loses it). Match the direct-decode wire shape.
            return ((microsoft.sql.DateTimeOffset) jdbc).getOffsetDateTime();
        }
        if (jdbc instanceof Timestamp) {
            // Legacy fallback: driver returned a UTC-normalized Timestamp. Re-express as
            // UTC +00:00 (best effort) rather than fabricating the original offset.
            return ((Timestamp) jdbc).toLocalDateTime().atOffset(ZoneOffset.UTC);
        }
        return OffsetDateTime.parse(jdbc.toString());
    }

    private static UUID toUuid(Object jdbc) {
        if (jdbc instanceof UUID) return (UUID) jdbc;
        return UUID.fromString(jdbc.toString());
    }

    /** Fixed-width char/nchar come padded from JDBC; strip like TypeCodec does. */
    private static String trimPadding(String s) {
        int end = s.length();
        while (end > 0 && s.charAt(end - 1) == ' ') end--;
        return s.substring(0, end);
    }
}
