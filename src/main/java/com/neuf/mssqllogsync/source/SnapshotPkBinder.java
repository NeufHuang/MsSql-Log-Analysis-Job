package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;

import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * Converts primary-key values between three representations used by the snapshot phase:
 *
 * <ol>
 *   <li><b>wire value</b> — the normalized form stored in event payloads (the same shape
 *       {@link JdbcValueNormalizer} produces, e.g. int {@code 42}, binary {@code "0x0102FF"},
 *       datetime {@code "2026-08-13T14:30:00"});</li>
 *   <li><b>cursor token</b> — the {@code toString()} of the wire value, persisted in
 *       checkpoint state as the shard lower bound;</li>
 *   <li><b>JDBC parameter</b> — the value bound to the {@code WHERE pk > ?} predicate.</li>
 * </ol>
 *
 * <p>The cursor token is simply {@code wire.toString()}, which is round-trip safe for every
 * wire shape this project produces. Binding back uses the column type name so SQL Server
 * performs the implicit conversion from the canonical string (ISO-8601 dates, {@code 0x…}
 * hex is parsed client-side to {@code byte[]} because the server does not accept the
 * {@code 0x} prefix on string-to-varbinary conversion).
 */
final class SnapshotPkBinder {

    private SnapshotPkBinder() {}

    /** Encode a wire PK value into a cursor token (checkpoint-safe string). */
    static String encode(Object wireValue) {
        if (wireValue == null) {
            throw new IllegalArgumentException("Cannot encode a null PK value (PK columns are NOT NULL)");
        }
        return wireValue.toString();
    }

    /** Decode a cursor token into a bindable JDBC parameter for the given column type. */
    static Object toJdbcValue(ColumnMeta col, String token) {
        if (token == null) {
            throw new IllegalArgumentException("Null cursor token for PK column " + col.getName());
        }
        String type = col.getTypeName() == null ? "" : col.getTypeName().toLowerCase();
        switch (type) {
            case "binary":
            case "varbinary":
                return parseHexToken(token);
            case "bit":
                return Boolean.parseBoolean(token);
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
                return new BigDecimal(token);
            default:
                // char/nchar/varchar/nvarchar/uniqueidentifier/date/time/datetime/
                // smalldatetime/datetime2/datetimeoffset: the canonical string is
                // accepted by SQL Server's implicit conversion in the WHERE predicate.
                return token;
        }
    }

    /** Parse a "0x…" hex wire string back into bytes. */
    static byte[] parseHexToken(String token) {
        if (!token.startsWith("0x")) {
            throw new IllegalArgumentException("Binary cursor token must start with 0x: " + token);
        }
        String hex = token.substring(2);
        if (hex.isEmpty()) return new byte[0];
        byte[] out = new byte[hex.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(hex.substring(i * 2, i * 2 + 2), 16);
        }
        return out;
    }

    /**
     * Decode the cursor tokens for a table's PK columns (in {@code column_id} order)
     * into bindable JDBC parameters. A null {@code tokens} list means "start of table".
     */
    static List<Object> toJdbcValues(TableMeta meta, List<String> tokens) {
        if (tokens == null) return null;
        List<ColumnMeta> pkCols = meta.getPrimaryKeyColumns();
        if (tokens.size() != pkCols.size()) {
            throw new IllegalArgumentException("Cursor token count " + tokens.size()
                    + " does not match PK column count " + pkCols.size()
                    + " for " + meta.fullName());
        }
        List<Object> values = new ArrayList<>(tokens.size());
        for (int i = 0; i < tokens.size(); i++) {
            values.add(toJdbcValue(pkCols.get(i), tokens.get(i)));
        }
        return values;
    }

    /** Bind PK parameters to a prepared statement at the given starting index (1-based). */
    static int bind(PreparedStatement ps, List<Object> jdbcValues, int startIndex) throws SQLException {
        for (int i = 0; i < jdbcValues.size(); i++) {
            ps.setObject(startIndex + i, jdbcValues.get(i));
        }
        return startIndex + jdbcValues.size();
    }
}
