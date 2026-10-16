package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * PkExtractor fast-path for compressed (CD) index records.
 *
 * <p>On a ROW/PAGE-compressed table the clustered index record in
 * {@code RowLog Contents 2} is itself a CD record: {@code [TagA(bit0=1)][TagB=colcount)]
 * [CD array][inline values]}. SQL Server only writes the key columns into this
 * fragment, so a single-column INT PK compresses to {@code 19 01 12 81}:
 * TagA=0x19 (compressed), count=1, nibble 2 (inline 1 byte), value 0x81 &rarr; 1.
 * Captured live on SQL Server 2019.
 */
class PkExtractorCompressedTest {

    private static TableMeta meta(List<ColumnMeta> cols) {
        return new TableMeta(1L, 2L, 3L, "dbo", "t_page", cols);
    }

    private static ColumnMeta pkInt() {
        return new ColumnMeta(1, "Id", 56, "int", 4, 10, 0, false, true, 0, 4, -1, 0,
                true, null, true);
    }

    @Test
    void extractsSingleIntPkFromCompressedIndexRecord() {
        TableMeta meta = meta(Arrays.asList(pkInt()));
        byte[] c2 = hex("19011281");

        Integer pk = PkExtractor.extractSingleIntPk(c2);
        assertEquals(1, pk);

        Object[] values = PkExtractor.extract(meta, c2);
        assertArrayEquals(new Object[]{1}, values);
    }

    @Test
    void returnsNullForCompressedRecordWithUnusableNibble() {
        TableMeta meta = meta(Arrays.asList(pkInt()));
        // nibble 0x0 (NULL) and 0xA (long region) cannot yield an inline key value
        assertNull(PkExtractor.extractSingleIntPk(hex("19010000")));
        assertNull(PkExtractor.extractSingleIntPk(hex("1901A000")));
        assertNull(PkExtractor.extract(meta, hex("19010000")));
    }

    @Test
    void returnsNullForPlainOrTruncatedRecords() {
        assertNull(PkExtractor.extractSingleIntPk(hex("16010000"))); // FLAG_FIXED, no payload
        assertNull(PkExtractor.extractSingleIntPk(hex("19")));       // truncated
        assertNull(PkExtractor.extractSingleIntPk(null));
    }

    @Test
    void rejectsMultiColumnKeysOnCompressedFastPath() {
        ColumnMeta second = new ColumnMeta(2, "Part", 56, "int", 4, 10, 0, false, true, 4, 4, -1, 1,
                true, null, true);
        TableMeta meta = meta(Arrays.asList(pkInt(), second));
        // Two key columns are not supported by the single-int fast path.
        assertNull(PkExtractor.extractSingleIntPk(hex("1902128182")));
        // The general path must not fabricate values either.
        assertNull(PkExtractor.extract(meta, hex("1902128182")));
    }

    private static byte[] hex(String s) {
        byte[] out = new byte[s.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(s.substring(2 * i, 2 * i + 2), 16);
        }
        return out;
    }
}
