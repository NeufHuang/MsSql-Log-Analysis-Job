package com.neuf.mssqllogsync.decode;

import com.neuf.mssqllogsync.event.ChangeEvent;
import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;

import java.util.Map;

/**
 * Decodes a compressed (CD) row from a SQL Server 2019 ROW/PAGE compressed table into
 * a column-name map, mirroring {@link RowDecoder}'s contract for uncompressed rows.
 *
 * <p>Value forms per type (all verified against SQL Server 2019 fixtures):
 * <ul>
 *   <li>int/bigint/smallint/tinyint/money/smallmoney — bias-inflated to the raw
 *       little-endian storage, then decoded by {@link TypeCodec}</li>
 *   <li>datetime (legacy) — bias-inflated; days = {@code v >> 32}, ticks = low 32 bits,
 *       rendered through {@link TypeCodec}'s raw-byte path</li>
 *   <li>decimal/numeric — base-1024 digit stream decoded directly</li>
 *   <li>nvarchar — SCSU when the stored length is odd, raw UTF-16LE when even</li>
 *   <li>everything else (date/time/datetime2/smalldatetime/float/real/uniqueidentifier/
 *       char/varchar/binary/varbinary) — verbatim bytes through {@link TypeCodec}</li>
 *   <li>bit — nibble-encoded (0xB = true, zero-length = false)</li>
 * </ul>
 *
 * <p>Unsupported columns follow the project-wide {@code <skip:reason>} contract.
 * datetimeoffset's CD form is not yet pinned down and is skipped with an explicit
 * reason until a fixture round covers it.
 */
public final class CompressedRowDecoder {

    private CompressedRowDecoder() {}

    public static boolean isCompressed(byte[] row) {
        return row != null && row.length >= 4 && (row[0] & 0x01) != 0;
    }

    public static Map<String, Object> decode(TableMeta meta, byte[] row) {
        CdRecordParser.CdRecord rec = CdRecordParser.parse(row);
        Map<String, Object> out = ChangeEvent.newRow();

        if (rec.columns.size() != meta.getColumnsPhysical().size()) {
            throw new com.neuf.mssqllogsync.decode.SchemaDriftException(
                    meta.fullName(), meta.getColumnsPhysical().size(), rec.columns.size());
        }

        int longIdx = 0;
        for (int i = 0; i < rec.columns.size(); i++) {
            ColumnMeta col = meta.getColumnsPhysical().get(i);
            CdRecordParser.CdColumn cd = rec.columns.get(i);
            if (!col.isSupported()) {
                out.put(col.getName(), "<skip:" + col.getUnsupportedReason() + ">");
                if (cd.longColumn()) {
                    longIdx++;
                }
                continue;
            }
            byte[] bytes;
            if (cd.isNull()) {
                out.put(col.getName(), null);
                continue;
            }
            if (cd.longColumn()) {
                bytes = rec.longData(longIdx++);
            } else if (cd.inline() || cd.zeroValue()) {
                bytes = slice(row, cd.offset(), cd.length());
            } else {
                bytes = null; // BIT_TRUE
            }
            out.put(col.getName(), decodeColumn(col, cd, bytes));
        }
        return out;
    }

    private static Object decodeColumn(ColumnMeta col, CdRecordParser.CdColumn cd, byte[] bytes) {
        switch (col.getTypeName()) {
            case "bit":
                if (cd.bitTrue()) {
                    return Boolean.TRUE;
                }
                if (cd.zeroValue()) {
                    return Boolean.FALSE;
                }
                return bytes != null && bytes.length > 0 && (bytes[0] & 0x01) != 0;
            case "tinyint":
            case "smallint":
            case "int":
            case "bigint":
            case "smallmoney":
            case "money": {
                if (cd.zeroValue()) {
                    return TypeCodec.decode(col, new byte[width(col)], 0, width(col));
                }
                long v = CompressedNumeric.inflate(bytes);
                return TypeCodec.decode(col, leBytes(v, width(col)), 0, width(col));
            }
            case "datetime": {
                if (cd.zeroValue()) {
                    return TypeCodec.decode(col, new byte[8], 0, 8);
                }
                long v = CompressedNumeric.inflate(bytes);
                return TypeCodec.decode(col, leBytes(v, 8), 0, 8);
            }
            case "decimal":
            case "numeric":
                return cd.zeroValue()
                        ? java.math.BigDecimal.ZERO
                        : CompressedNumeric.decimal(bytes, col.getScale());
            case "nvarchar":
                return ScsuDecoder.decode(bytes != null ? bytes : new byte[0]);
            default:
                if (bytes == null) {
                    return null;
                }
                if (col.getTypeName().equals("datetimeoffset")) {
                    // CD form not yet pinned (9 verbatim bytes observed); fail safe.
                    return "<skip:datetimeoffset-cd-unsupported>";
                }
                return TypeCodec.decode(col, bytes, 0, bytes.length);
        }
    }

    private static byte[] slice(byte[] row, int off, int len) {
        if (len == 0) {
            return new byte[0];
        }
        byte[] out = new byte[len];
        System.arraycopy(row, off, out, 0, len);
        return out;
    }

    private static byte[] leBytes(long v, int width) {
        byte[] out = new byte[width];
        for (int i = 0; i < width; i++) {
            out[i] = (byte) (v >>> (8 * i));
        }
        return out;
    }

    private static int width(ColumnMeta col) {
        switch (col.getTypeName()) {
            case "tinyint":
                return 1;
            case "smallint":
            case "smallmoney":
                return 2;
            case "int":
                return 4;
            default: // bigint, money
                return 8;
        }
    }
}
