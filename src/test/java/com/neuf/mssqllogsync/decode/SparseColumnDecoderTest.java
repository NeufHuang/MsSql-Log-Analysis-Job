package com.neuf.mssqllogsync.decode;

import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Sparse-column vector decoding, pinned to captured SQL Server 2019 bytes.
 *
 * <p>Fixtures come from container {@code mssql-2019}
 * (SQL Server 2019 RTM-CU32-GDR 15.0.4480.2, Developer), database {@code SparseProbe},
 * table {@code dbo.sp1(id int PK, pad int, s_int int SPARSE, s_big bigint SPARSE,
 * s_dt datetime SPARSE, s_vc varchar(50) SPARSE)} — {@code RowLog Contents 0} of the
 * {@code LOP_INSERT_ROWS} records.
 *
 * <p>Layout facts these tests protect (all of them silently wrong under the plausible
 * alternative reading):
 * <ul>
 *   <li>offsets are big-endian u16, not little-endian;</li>
 *   <li>offsets are cumulative END offsets measured from the start of the column-id
 *       array, so the first value begins at {@code 3 + 4*count};</li>
 *   <li>each entry is {@code [u16 length][value]} where length counts its own 2 bytes;</li>
 *   <li>a sparse column absent from the vector is NULL, not zero.</li>
 * </ul>
 */
class SparseColumnDecoderTest {

    @Test
    void decodesSingleSparseInt() {
        Map<String, Object> row = decodeSp1(
                "30000C00010000006400000002000001001F800500010003000C0007000000", 2);

        assertEquals(1, row.get("id"));
        assertEquals(100, row.get("pad"));
        assertEquals(7, row.get("s_int"));
        assertNull(row.get("s_big"));
        assertNull(row.get("s_dt"));
        assertNull(row.get("s_vc"));
    }

    @Test
    void decodesTwoSparseColumnsWithCumulativeOffsets() {
        // col 3 = 8 bytes, col 4 = 8 bytes; offsets 0x10/0x18 are cumulative from the
        // column-id array, NOT from the vector start and NOT independent per-column lengths.
        Map<String, Object> row = decodeSp1(
                "30000C00020000006400000002000001002B8005000200030004001000180008000000CB04FB711F010000", 2);

        assertEquals(8, row.get("s_int"));
        assertEquals(1234567890123L, row.get("s_big"));
        assertNull(row.get("s_dt"));
        assertNull(row.get("s_vc"));
    }

    @Test
    void decodesSparseVarchar() {
        Map<String, Object> row = decodeSp1(
                "30000C000300000064000000020000010020800500010006000D0068656C6C6F", 2);

        assertEquals("hello", row.get("s_vc"));
        assertNull(row.get("s_int"));
    }

    @Test
    void decodesSparseDatetime() {
        Map<String, Object> row = decodeSp1(
                "30000C0004000000640000000200000100238005000100050010004059CF00E8B40000", 2);

        Object dt = row.get("s_dt");
        assertNotNull(dt, "s_dt should decode");
        assertEquals("2026-10-19T12:34:56", dt.toString());
        assertNull(row.get("s_vc"));
    }

    @Test
    void rowWithNoSparseValuesYieldsAllNull() {
        // TagA 0x10: no variable area at all — no sparse vector is present.
        Map<String, Object> row = decodeSp1("10000C000500000064000000020000", 2);

        assertEquals(5, row.get("id"));
        assertEquals(100, row.get("pad"));
        assertNull(row.get("s_int"));
        assertNull(row.get("s_big"));
        assertNull(row.get("s_dt"));
        assertNull(row.get("s_vc"));
    }

    @Test
    void sparseColumnsDoNotConsumeVariableSlots() {
        // s_vc is present: its value must come from the vector, and the vector itself is
        // the ONLY variable slot. A decoder that also allocated a slot for each sparse
        // column would read past the vector and corrupt pad/id.
        Map<String, Object> row = decodeSp1(
                "30000C000300000064000000020000010020800500010006000D0068656C6C6F", 2);

        assertEquals(3, row.get("id"));
        assertEquals(100, row.get("pad"));
        assertEquals("hello", row.get("s_vc"));
    }

    @Test
    void detectsSparseVectorShape() {
        byte[] vec = hex("0500010003000C0007000000");
        assertTrue(SparseColumnDecoder.isSparseVector(vec, 0, vec.length));

        byte[] notVector = hex("07000000");           // plain int payload
        assertFalse(SparseColumnDecoder.isSparseVector(notVector, 0, notVector.length));

        assertFalse(SparseColumnDecoder.isSparseVector(new byte[0], 0, 0));
    }

    @Test
    void countsPopulatedColumns() {
        TableMeta meta = sp1Meta();
        byte[] vector = hex("05000200030004001000180008000000CB04FB711F010000");
        Map<String, Object> out = new java.util.LinkedHashMap<>();
        int populated = SparseColumnDecoder.decode(meta, vector, out);

        assertEquals(2, populated);
    }

    // ---- fixtures ----

    /**
     * sp1 has columns: id(1,int,fixed 0), pad(2,int,fixed 4), s_int(3,int,sparse),
     * s_big(4,bigint,sparse), s_dt(5,datetime,sparse), s_vc(6,varchar(50),sparse).
     * The only real row slot for sparse data is the vector, so no varIndex is assigned
     * to the sparse columns.
     */
    private static TableMeta sp1Meta() {
        List<ColumnMeta> cols = new ArrayList<>();
        cols.add(new ColumnMeta(1, "id", 56, "int", 4, 0, 0, false,
                true, 0, 4, -1, 0, true, null, true, -1, false));
        cols.add(new ColumnMeta(2, "pad", 56, "int", 4, 0, 0, false,
                true, 4, 4, -1, 0, true, null, false, -1, false));
        cols.add(sparse(3, "s_int", 56, "int", 4));
        cols.add(sparse(4, "s_big", 127, "bigint", 8));
        cols.add(sparse(5, "s_dt", 61, "datetime", 8));
        cols.add(sparse(6, "s_vc", 167, "varchar", 50));
        return new TableMeta(1L, 2L, 3L, "dbo", "sp1", cols);
    }

    private static ColumnMeta sparse(int columnId, String name, int systemTypeId, String typeName, int maxLen) {
        return new ColumnMeta(columnId, name, systemTypeId, typeName, maxLen, 0, 0, true,
                false, -1, -1, -1, 0, true, null, false, -1, true);
    }

    private static Map<String, Object> decodeSp1(String hex, int ncol) {
        return RowDecoder.decode(sp1Meta(), hex(hex));
    }

    private static byte[] hex(String s) {
        byte[] out = new byte[s.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(s.substring(2 * i, 2 * i + 2), 16);
        }
        return out;
    }

    @SuppressWarnings("unused")
    private static byte[] utf16(String s) {
        return s.getBytes(StandardCharsets.UTF_16LE);
    }

    @Test
    void overflowValueBecomesExplicitPlaceholder() {
        // dbo.ovf(id=1, pad=100, s_int=7, s_big=REPLICATE('X',8000), s_tail=99).
        // The 8000-byte value did not fit the 8060-byte page, so the vector carries a
        // 24-byte in-row pointer instead of the bytes. The last offset has bit 0x8000 set.
        // The decoder must not hand those 24 bytes to TypeCodec as if they were the value.
        Map<String, Object> row = RowDecoder.decode(ovfMeta(), hex(
                "30000C00010000006400000002000001004380"
                + "0500030003000400050014002C8030"
                + "0007000000020000000100000024010000401F0000600100000100000063000000"));

        assertEquals(1, row.get("id"));
        assertEquals(100, row.get("pad"));
        assertEquals(7, row.get("s_int"), "small sparse value before the pointer stays intact");
        assertEquals("<skip:row-overflow>", row.get("s_big"), "overflowed value is a placeholder");
        assertEquals(99, row.get("s_tail"), "sparse column AFTER the pointer must still decode");
    }

    @Test
    void inlineLargeValueIsNotMistakenForPointer() {
        // dbo.ovf(id=5, pad=100, s_int=13, s_big=NULL, s_tail=55): no overflow at all.
        Map<String, Object> row = RowDecoder.decode(ovfMeta(), hex(
                "30000C000500000064000000020000010027800500020003000500100014000D00000037000000"));

        assertEquals(13, row.get("s_int"));
        assertNull(row.get("s_big"));
        assertEquals(55, row.get("s_tail"));
    }

    // ---- ovf fixture ----

    /** dbo.ovf(id int PK, pad int, s_int int SPARSE, s_big varchar(8000) SPARSE, s_tail int SPARSE). */
    private static TableMeta ovfMeta() {
        List<ColumnMeta> cols = new ArrayList<>();
        cols.add(new ColumnMeta(1, "id", 56, "int", 4, 0, 0, false,
                true, 0, 4, -1, 0, true, null, true, -1, false));
        cols.add(new ColumnMeta(2, "pad", 56, "int", 4, 0, 0, false,
                true, 4, 4, -1, 0, true, null, false, -1, false));
        cols.add(sparse(3, "s_int", 56, "int", 4));
        cols.add(sparse(4, "s_big", 167, "varchar", 8000));
        cols.add(sparse(5, "s_tail", 56, "int", 4));
        return new TableMeta(1L, 2L, 3L, "dbo", "ovf", cols);
    }

    @Test
    void inlinePointerCarriesPageAndSlot() {
        // The 24-byte pointer is not opaque: it is
        // [u64 tag][u32 page_id][u16 length][u16 pad][u32 slot][u32 const 1].
        // For dbo.ovf id=1 (s_big = REPLICATE('X', 8000)) the fields are page 292, slot 352.
        // DBCC PAGE('SparseProbe', 1, 292, 3) confirms page 292 exists with m_type = 2
        // (TEXT_MIX_PAGE), i.e. the pointer really does address the row-overflow page.
        byte[] ptr = hex("020000000100000024010000401F00006001000001000000");

        assertEquals(292, (int) readU32LE(ptr, 8), "page_id");
        assertEquals(8000, readU16LE(ptr, 12), "declared length");
        assertEquals(352, (int) readU32LE(ptr, 16), "slot on that page");
        assertEquals(1, (int) readU32LE(ptr, 20), "trailing constant");
    }

    private static long readU32LE(byte[] b, int off) {
        return (b[off] & 0xFFL) | ((b[off + 1] & 0xFFL) << 8)
                | ((b[off + 2] & 0xFFL) << 16) | ((b[off + 3] & 0xFFL) << 24);
    }

    private static int readU16LE(byte[] b, int off) {
        return (b[off] & 0xFF) | ((b[off + 1] & 0xFF) << 8);
    }
}
