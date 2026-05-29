package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Extracts the primary-key value(s) from RowLog Contents 2 bytes.
 *
 * <h2>Verified Layout</h2>
 * <pre>
 * Fixed-length keys (flag byte = 0x16):
 *   [0x16] [key_col1 bytes LE] [key_col2 bytes LE]... [num_key_cols(1)] [00] [00]
 *
 * Variable-length keys (flag byte = 0x36):
 *   [0x36] [7-byte header] [key_bytes (ASCII/UTF8)]
 *
 * Heap tables (LCX_HEAP):
 *   Contents 2 = NULL — no clustered key.
 * </pre>
 *
 * <p>This class handles single-column INT PK as the fast path (the most common scenario
 * for SyncOrders-like tables). Other key types are supported for generality.
 */
public final class PkExtractor {

    /** Flag byte indicating all key columns are fixed-length. */
    private static final int FLAG_FIXED = 0x16;
    /** Flag byte indicating at least one key column is variable-length. */
    private static final int FLAG_VAR = 0x36;
    /** Header size for variable-length keys: flag(1) + 7-byte offset array = 8 total. */
    private static final int VAR_HEADER_LEN = 8;

    private PkExtractor() {}

    /**
     * Convenience: build a PK column-name → value map from a decoded {@code Object[]} returned
     * by {@link #extract(TableMeta, byte[])}. Returns null if either argument is invalid or
     * the lengths do not match.
     */
    public static Map<String, Object> asMap(TableMeta meta, Object[] pkValues) {
        if (pkValues == null || meta == null || !meta.hasPrimaryKey()) return null;
        List<ColumnMeta> pkCols = meta.getPrimaryKeyColumns();
        if (pkCols.size() != pkValues.length) return null;
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < pkCols.size(); i++) {
            m.put(pkCols.get(i).getName(), pkValues[i]);
        }
        return m;
    }

    /**
     * Convenience: extract PK values directly from a decoded full row map (e.g. INSERT.after
     * or DELETE.before) by looking up each PK column name. Returns null if any PK column is
     * absent from the row.
     */
    public static Map<String, Object> fromRowMap(TableMeta meta, Map<String, Object> row) {
        if (row == null || meta == null || !meta.hasPrimaryKey()) return null;
        Map<String, Object> m = new LinkedHashMap<>();
        for (ColumnMeta c : meta.getPrimaryKeyColumns()) {
            if (!row.containsKey(c.getName())) return null;
            m.put(c.getName(), row.get(c.getName()));
        }
        return m;
    }

    /**
     * Extracts the primary-key column values from Contents 2 bytes.
     *
     * @param meta      table metadata (provides PK column list and their types/lengths)
     * @param contents2 raw RowLog Contents 2 bytes from fn_dblog
     * @return array of PK values in column_id order, or {@code null} if extraction fails
     */
    public static Object[] extract(TableMeta meta, byte[] contents2) {
        if (contents2 == null || contents2.length == 0) return null;
        if (!meta.hasPrimaryKey()) return null;

        List<ColumnMeta> pkCols = meta.getPrimaryKeyColumns();
        int flag = contents2[0] & 0xFF;

        if (flag == FLAG_FIXED) {
            return extractFixed(pkCols, contents2);
        } else if (flag == FLAG_VAR) {
            return extractVariable(pkCols, contents2);
        }
        // Unknown flag — cannot decode
        return null;
    }

    /**
     * Fast-path: extracts a single INT PK. Returns null on failure.
     */
    public static Integer extractSingleIntPk(byte[] contents2) {
        if (contents2 == null || contents2.length < 5) return null;
        if ((contents2[0] & 0xFF) != FLAG_FIXED) return null;
        return readI32LE(contents2, 1);
    }

    // =========================================================================
    // Fixed-key decoding
    // =========================================================================

    private static Object[] extractFixed(List<ColumnMeta> pkCols, byte[] c2) {
        Object[] result = new Object[pkCols.size()];
        int offset = 1; // skip flag byte

        for (int i = 0; i < pkCols.size(); i++) {
            ColumnMeta col = pkCols.get(i);
            int len = col.getFixedLength();
            if (offset + len > c2.length) return null; // truncated

            result[i] = decodeFixedValue(col, c2, offset, len);
            if (result[i] == null) return null; // unsupported type
            offset += len;
        }
        return result;
    }

    private static Object decodeFixedValue(ColumnMeta col, byte[] buf, int offset, int len) {
        switch (col.getTypeName().toLowerCase()) {
            case "int":
                return readI32LE(buf, offset);
            case "bigint":
                return readI64LE(buf, offset);
            case "smallint":
                return (int) readI16LE(buf, offset);
            case "tinyint":
                return buf[offset] & 0xFF;
            case "uniqueidentifier":
                return decodeGuid(buf, offset);
            default:
                // Fallback: return raw bytes for unknown fixed types
                byte[] raw = new byte[len];
                System.arraycopy(buf, offset, raw, 0, len);
                return raw;
        }
    }

    // =========================================================================
    // Variable-key decoding (single VARCHAR/NVARCHAR PK)
    // =========================================================================

    private static Object[] extractVariable(List<ColumnMeta> pkCols, byte[] c2) {
        if (pkCols.size() != 1) {
            // Composite variable-length keys have complex offset arrays; not yet supported.
            return null;
        }
        ColumnMeta col = pkCols.get(0);
        if (c2.length <= VAR_HEADER_LEN) return null;

        int keyLen = c2.length - VAR_HEADER_LEN;
        String typeName = col.getTypeName().toLowerCase();

        if ("varchar".equals(typeName) || "char".equals(typeName)) {
            String val = new String(c2, VAR_HEADER_LEN, keyLen, StandardCharsets.ISO_8859_1);
            return new Object[]{val};
        } else if ("nvarchar".equals(typeName) || "nchar".equals(typeName)) {
            String val = new String(c2, VAR_HEADER_LEN, keyLen, StandardCharsets.UTF_16LE);
            return new Object[]{val};
        }
        return null;
    }

    // =========================================================================
    // Binary utilities
    // =========================================================================

    private static short readI16LE(byte[] b, int off) {
        return (short) ((b[off] & 0xFF) | ((b[off + 1] & 0xFF) << 8));
    }

    private static int readI32LE(byte[] b, int off) {
        return (b[off] & 0xFF) | ((b[off + 1] & 0xFF) << 8)
                | ((b[off + 2] & 0xFF) << 16) | ((b[off + 3] & 0xFF) << 24);
    }

    private static long readI64LE(byte[] b, int off) {
        return ((long)(b[off] & 0xFF)) | (((long)(b[off + 1] & 0xFF)) << 8)
                | (((long)(b[off + 2] & 0xFF)) << 16) | (((long)(b[off + 3] & 0xFF)) << 24)
                | (((long)(b[off + 4] & 0xFF)) << 32) | (((long)(b[off + 5] & 0xFF)) << 40)
                | (((long)(b[off + 6] & 0xFF)) << 48) | (((long)(b[off + 7] & 0xFF)) << 56);
    }

    private static int readU16LE(byte[] b, int off) {
        return (b[off] & 0xFF) | ((b[off + 1] & 0xFF) << 8);
    }

    private static String decodeGuid(byte[] buf, int off) {
        long d1 = ((long) readI32LE(buf, off)) & 0xFFFFFFFFL;
        int d2 = readU16LE(buf, off + 4);
        int d3 = readU16LE(buf, off + 6);
        return String.format("%08x-%04x-%04x-%02x%02x-%02x%02x%02x%02x%02x%02x",
                d1, d2, d3,
                buf[off + 8] & 0xFF, buf[off + 9] & 0xFF,
                buf[off + 10] & 0xFF, buf[off + 11] & 0xFF,
                buf[off + 12] & 0xFF, buf[off + 13] & 0xFF,
                buf[off + 14] & 0xFF, buf[off + 15] & 0xFF);
    }
}
