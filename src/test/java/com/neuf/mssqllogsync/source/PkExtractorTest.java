package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * PK values extracted from RowLog Contents 2 must have the same wire representation
 * as the same column decoded from a full row image (TypeCodec), otherwise INSERT and
 * UPDATE events of one row carry different key values and break keyBy/pk routing,
 * Kafka record keys, and enrich fetch parameter binding.
 */
class PkExtractorTest {

    private static ColumnMeta pkCol(int columnId, String typeName, int fixedLength, int scale) {
        return new ColumnMeta(columnId, "k" + columnId, 0, typeName,
                fixedLength, 18, scale, false,
                true, 0, fixedLength, -1, columnId - 1,
                true, null, true);
    }

    private static TableMeta table(ColumnMeta... pkCols) {
        return new TableMeta(1L, 1L, 1L, "dbo", "T", Arrays.asList(pkCols));
    }

    @Test
    void decimalPkDecodesAsBigDecimalMatchingTypeCodec() {
        // decimal(9,2) = 5 bytes: sign(1) + 4-byte little-endian magnitude. 123.45 -> 12345.
        TableMeta meta = table(pkCol(1, "decimal", 5, 2));
        byte[] contents2 = new byte[]{0x16, 1, 0x39, 0x30, 0x00, 0x00};
        Object[] pk = PkExtractor.extract(meta, contents2);
        assertNotNull(pk);
        assertEquals(1, pk.length);
        assertEquals(new BigDecimal("123.45"), pk[0]);
    }

    @Test
    void binaryPkDecodesAsHexStringMatchingTypeCodec() {
        // binary(3): fixed length 3.
        TableMeta meta = table(pkCol(1, "binary", 3, 0));
        byte[] contents2 = new byte[]{0x16, 1, 2, (byte) 0xFF};
        Object[] pk = PkExtractor.extract(meta, contents2);
        assertNotNull(pk);
        assertEquals(1, pk.length);
        assertEquals("0x0102FF", pk[0]);
    }

    @Test
    void charPkTrimsPaddingMatchingTypeCodec() {
        // char(4) storing "AB" is padded with two spaces.
        TableMeta meta = table(pkCol(1, "char", 4, 0));
        byte[] contents2 = new byte[]{0x16, 'A', 'B', ' ', ' '};
        Object[] pk = PkExtractor.extract(meta, contents2);
        assertNotNull(pk);
        assertEquals(1, pk.length);
        assertEquals("AB", pk[0]);
    }

    @Test
    void intPkStillDecodesAsInteger() {
        TableMeta meta = table(pkCol(1, "int", 4, 0));
        byte[] contents2 = new byte[]{0x16, 42, 0, 0, 0};
        Object[] pk = PkExtractor.extract(meta, contents2);
        assertNotNull(pk);
        assertEquals(42, pk[0]);
    }

    @Test
    void unknownFixedTypeYieldsNoCodecPlaceholderInsteadOfByteArray() {
        // A fixed type with no codec must NOT come back as byte[] (identity keys);
        // TypeCodec returns a deterministic "<no-codec:...>" string.
        ColumnMeta weird = pkCol(1, "sql_variant", 4, 0);
        TableMeta meta = table(weird);
        byte[] contents2 = new byte[]{0x16, 1, 2, 3, 4};
        Object[] pk = PkExtractor.extract(meta, contents2);
        assertNotNull(pk);
        assertEquals("<no-codec:sql_variant>", pk[0]);
    }

    @Test
    void truncatedContents2StillRejected() {
        TableMeta meta = table(pkCol(1, "int", 4, 0));
        byte[] contents2 = new byte[]{0x16, 42, 0}; // too short
        assertNull(PkExtractor.extract(meta, contents2));
    }

    @Test
    void unsupportedFixedPkColumnYieldsNullInsteadOfPlaceholderKey() {
        // A PK whose type has no wire-consistent codec (e.g. timestamp/rowversion)
        // must fail extraction entirely — emitting "<skip:...>" as a key value would
        // break keyBy routing, Kafka keys, and enrich parameter binding.
        ColumnMeta rowver = new ColumnMeta(1, "Ver", 189, "timestamp", 8, 0, 0, false,
                true, 0, 8, -1, 0, false, "unsupported_type:timestamp", true);
        TableMeta meta = table(rowver);
        byte[] contents2 = new byte[]{0x16, 1, 2, 3, 4, 5, 6, 7, 8};
        assertNull(PkExtractor.extract(meta, contents2));
    }
}
