package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.decode.TypeCodec;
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

        // CD/compressed index record (ROW/PAGE compressed table): TagA bit0 set.
        // SQL Server writes only the key columns into this fragment as a CD record
        // ([TagA][TagB=count][CD array][inline values]); a single-column INT PK shows
        // up as 19 01 12 81. Verified on SQL Server 2019.
        if ((contents2[0] & 0x01) != 0) {
            return extractCompressed(pkCols, contents2);
        }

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
        if (contents2 == null || contents2.length < 4) return null;
        // CD-record form: TagA bit0 set, single column, nibble 2 (inline 1 byte), int value.
        if ((contents2[0] & 0x01) != 0) {
            int count = contents2[1] & 0xFF;
            int nibble = ((contents2[1] & 0x80) == 0 && count == 1) ? (contents2[2] & 0x0F) : -1;
            if (nibble != 2) return null; // only the single-inline-byte INT form
            // CD numerics are bias-inflated: (byte)(0x81 - 0x80) = 1
            return (int) (byte) (contents2[3] - 0x80);
        }
        if ((contents2[0] & 0xFF) != FLAG_FIXED) return null;
        if (contents2.length < 5) return null;
        return readI32LE(contents2, 1);
    }

    // =========================================================================
    // CD (compressed) index-record decoding
    // =========================================================================

    /**
     * Decodes a CD index-record fragment holding the key columns. Only inline nibble
     * forms (nibble 1..9) are decodable here — NULL (0x0), long (0xA) and multi-column
     * keys are rejected and fall back to the enriched path upstream.
     */
    private static Object[] extractCompressed(List<ColumnMeta> pkCols, byte[] c2) {
        if (pkCols.size() != 1) {
            return null; // composite compressed keys: not supported on the fast path
        }
        ColumnMeta col = pkCols.get(0);
        if (!col.isSupported()) return null;
        if (c2.length < 4) return null;

        int count = c2[1] & 0xFF;
        if ((c2[1] & 0x80) != 0 || count != 1) return null;
        int nibble = c2[2] & 0x0F;
        if (nibble < 1 || nibble > 9) return null;

        int len = nibble - 1;
        int off = 3;
        if (off + len > c2.length) return null;

        if (len == 0) {
            // zero-length inline value: numeric 0 / empty string
            return new Object[]{TypeCodec.decode(col, new byte[widthOf(col)], 0, widthOf(col))};
        }
        byte[] value = java.util.Arrays.copyOfRange(c2, off, off + len);
        // Numeric CD values are bias-inflated big-endian; inflate to the raw
        // little-endian storage before handing to TypeCodec.
        switch (col.getTypeName()) {
            case "tinyint":
            case "smallint":
            case "int":
            case "bigint":
            case "smallmoney":
            case "money": {
                long v = com.neuf.mssqllogsync.decode.CompressedNumeric.inflate(value);
                byte[] raw = new byte[widthOf(col)];
                for (int i = 0; i < raw.length; i++) {
                    raw[i] = (byte) (v >>> (8 * i));
                }
                return new Object[]{TypeCodec.decode(col, raw, 0, raw.length)};
            }
            default:
                return new Object[]{TypeCodec.decode(col, value, 0, value.length)};
        }
    }

    private static int widthOf(ColumnMeta col) {
        switch (col.getTypeName()) {
            case "tinyint":
                return 1;
            case "smallint":
            case "smallmoney":
                return 2;
            case "int":
                return 4;
            default:
                return 8;
        }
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
            if (!col.isSupported()) return null; // no wire-consistent representation possible

            result[i] = decodeFixedValue(col, c2, offset, len);
            if (result[i] == null) return null; // unsupported type
            offset += len;
        }
        return result;
    }

    /**
     * Decode a fixed-length PK value via {@link TypeCodec} so it matches the wire
     * format of the same column decoded from INSERT/DELETE row images. A raw byte[]
     * fallback here would make INSERT and UPDATE events carry different key
     * representations (object identity vs value), breaking keyBy/pk routing,
     * Kafka record keys, and enrich fetch parameter binding for decimal/char/
     * binary/uniqueidentifier keys.
     */
    private static Object decodeFixedValue(ColumnMeta col, byte[] buf, int offset, int len) {
        return TypeCodec.decode(col, buf, offset, len);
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
        if (!col.isSupported()) return null; // no wire-consistent representation possible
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

    private static int readI32LE(byte[] b, int off) {
        return (b[off] & 0xFF) | ((b[off + 1] & 0xFF) << 8)
                | ((b[off + 2] & 0xFF) << 16) | ((b[off + 3] & 0xFF) << 24);
    }
}
