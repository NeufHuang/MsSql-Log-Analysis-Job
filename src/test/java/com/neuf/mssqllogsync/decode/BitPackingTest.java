package com.neuf.mssqllogsync.decode;

import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * SQL Server packs ALL bit columns of a table into ceil(n/8) shared bytes (LSB first,
 * column_id order); the packed group sits in the fixed area at the position of the
 * first bit column. Fixtures below are real row hex captured from SQL Server 2019
 * (tables: id INT PK, bit columns, one INT payload).
 */
class BitPackingTest {

    private static ColumnMeta intCol(int columnId, String name, int offset) {
        return new ColumnMeta(columnId, name, 56, "int",
                4, 10, 0, false,
                true, offset, 4, -1, columnId - 1,
                true, null, columnId == 1);
    }

    private static ColumnMeta bitCol(int columnId, String name, int byteOffset, int bitPos) {
        return new ColumnMeta(columnId, name, 104, "bit",
                1, 1, 0, false,
                true, byteOffset, 1, -1, columnId - 1,
                true, null, false, bitPos);
    }

    private static Map<String, Object> decode(byte[] hex, ColumnMeta... cols) {
        TableMeta meta = new TableMeta(1L, 1L, 1L, "dbo", "T", Arrays.asList(cols));
        return RowDecoder.decode(meta, hex);
    }

    private static byte[] hex(String s) {
        return HexUtil.parseHex(s);
    }

    @Test
    void twoConsecutiveBitsShareOneByte() {
        // id=1, b1=1, b2=0, val=100  ->  fixed: 01 00 00 00 | 05 | 64 00 00 00
        Map<String, Object> row = decode(hex("10000D00010000000564000000040000"),
                intCol(1, "id", 0), bitCol(2, "b1", 4, 0), bitCol(3, "b2", 4, 1),
                intCol(4, "val", 5));
        assertEquals(1, row.get("id"));
        assertEquals(true, row.get("b1"));
        assertEquals(false, row.get("b2"));
        assertEquals(100, row.get("val"));
    }

    @Test
    void bitsPackAcrossAnInterleavedIntColumn() {
        // id=1, b1=1, mid=500, b2=1  ->  fixed: 01 00 00 00 | 13 | F4 01 00 00
        Map<String, Object> row = decode(hex("10000D000100000013F4010000040000"),
                intCol(1, "id", 0), bitCol(2, "b1", 4, 0), intCol(3, "mid", 5),
                bitCol(4, "b2", 4, 1));
        assertEquals(1, row.get("id"));
        assertEquals(true, row.get("b1"));
        assertEquals(500, row.get("mid"));
        assertEquals(true, row.get("b2"));
    }

    @Test
    void nineBitsSpanTwoBytes() {
        // id=1, b1..b9 = 1,0,1,0,1,0,1,0,1, val=999
        // fixed: 01 00 00 00 | 55 | A3 | E7 03 00 00
        Map<String, Object> row = decode(hex("10000E000100000055A3E70300000B000000"),
                intCol(1, "id", 0),
                bitCol(2, "b1", 4, 0), bitCol(3, "b2", 4, 1), bitCol(4, "b3", 4, 2),
                bitCol(5, "b4", 4, 3), bitCol(6, "b5", 4, 4), bitCol(7, "b6", 4, 5),
                bitCol(8, "b7", 4, 6), bitCol(9, "b8", 4, 7), bitCol(10, "b9", 5, 0),
                intCol(11, "val", 6));
        assertEquals(1, row.get("id"));
        assertEquals(true, row.get("b1"));
        assertEquals(false, row.get("b2"));
        assertEquals(true, row.get("b3"));
        assertEquals(false, row.get("b4"));
        assertEquals(true, row.get("b5"));
        assertEquals(false, row.get("b6"));
        assertEquals(true, row.get("b7"));
        assertEquals(false, row.get("b8"));
        assertEquals(true, row.get("b9"));
        assertEquals(999, row.get("val"));
    }

    @Test
    void modifyRowReportsOnlyActuallyChangedBits() {
        // Byte 0x05 (b1=1,b2=0) -> 0x06 (b1=0,b2=1): both bits change.
        TableMeta meta = new TableMeta(1L, 1L, 1L, "dbo", "T",
                Arrays.asList(intCol(1, "id", 0), bitCol(2, "b1", 4, 0), bitCol(3, "b2", 4, 1)));
        ModifyRowDecoder.Result r = ModifyRowDecoder.analyze(
                meta, 8, hex("05"), hex("06")); // offsetInRow=4(header)+4(id)
        assertEquals(true, r.decoded.get("b1").getBefore());
        assertEquals(false, r.decoded.get("b1").getAfter());
        assertEquals(false, r.decoded.get("b2").getBefore());
        assertEquals(true, r.decoded.get("b2").getAfter());
    }

    @Test
    void modifyRowSkipsUnchangedSiblingBit() {
        // Byte 0x05 (b1=1,b2=0) -> 0x07 (b1=1,b2=1): b1 unchanged, b2 changed.
        TableMeta meta = new TableMeta(1L, 1L, 1L, "dbo", "T",
                Arrays.asList(intCol(1, "id", 0), bitCol(2, "b1", 4, 0), bitCol(3, "b2", 4, 1)));
        ModifyRowDecoder.Result r = ModifyRowDecoder.analyze(
                meta, 8, hex("05"), hex("07"));
        assertEquals(1, r.decoded.size());
        assertEquals(false, r.decoded.get("b2").getBefore());
        assertEquals(true, r.decoded.get("b2").getAfter());
    }
}
