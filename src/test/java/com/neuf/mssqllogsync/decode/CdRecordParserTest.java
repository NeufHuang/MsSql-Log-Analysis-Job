package com.neuf.mssqllogsync.decode;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CD-array walk. Fixture t_page (6 cols: id INT PK, s NVARCHAR(200), d DECIMAL(18,4),
 * m MONEY, b BIT, dt DATETIME2(7)) captured from SQL Server 2019, DATA_COMPRESSION=PAGE.
 */
class CdRecordParserTest {

    private static byte[] tPage() {
        StringBuilder sb = new StringBuilder("2106A2569B81C41EDC8C54BADE68B1CB7CFD7669404A0B010100C900");
        for (int i = 0; i < 200; i++) sb.append("41");
        sb.append("10");
        byte[] out = new byte[sb.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(sb.substring(2 * i, 2 * i + 2), 16);
        }
        return out;
    }

    @Test
    void parsesTPageColumnDescriptors() {
        CdRecordParser.CdRecord rec = CdRecordParser.parse(tPage());

        assertEquals(6, rec.columns.size());
        // nibbles: id=2(len1) s=A(long) d=6(len5) m=5(len4) b=B(bit=1) dt=9(len8)
        CdRecordParser.CdColumn id = rec.columns.get(0);
        assertTrue(id.inline());
        assertEquals(1, id.length());
        assertEquals(0x81, tPage()[id.offset()] & 0xFF);

        CdRecordParser.CdColumn s = rec.columns.get(1);
        assertTrue(s.longColumn());

        CdRecordParser.CdColumn d = rec.columns.get(2);
        assertEquals(5, d.length());
        CdRecordParser.CdColumn m = rec.columns.get(3);
        assertEquals(4, m.length());
        CdRecordParser.CdColumn b = rec.columns.get(4);
        assertTrue(b.bitTrue());
        CdRecordParser.CdColumn dt = rec.columns.get(5);
        assertEquals(8, dt.length());
    }

    @Test
    void extractsLongRegionOffsets() {
        CdRecordParser.CdRecord rec = CdRecordParser.parse(tPage());
        // long region: header 01, count=1, end offset=201 -> 200 'A' bytes + trailing pad 0x10
        assertEquals(1, rec.longCount);
        assertEquals(201, rec.longEnd(0));
        assertEquals(28, rec.longDataStart);
        byte[] data = rec.longData(0);
        assertEquals(0x41, data[0] & 0xFF);
        assertEquals(0x10, data[data.length - 1] & 0xFF);
    }

    @Test
    void rejectsUncompressedRecord() {
        byte[] plain = hex("30002200010000000115CD5B0700000000B168DE3A");
        assertThrows(IllegalArgumentException.class, () -> CdRecordParser.parse(plain));
    }

    @Test
    void parsesNullZeroAndBitNibbles() {
        // zc (id INT PK, a INT NULL -> entry 0) and zb0/zb1 (bit cols via entries 1 / 0xB)
        CdRecordParser.CdRecord nullRec = CdRecordParser.parse(hex("010202810D00000060"));
        assertEquals(CdRecordParser.Kind.NULL, nullRec.columns.get(1).kind());

        CdRecordParser.CdRecord bit0 = CdRecordParser.parse(hex("010212810D00000060"));
        assertTrue(bit0.columns.get(1).zeroValue());

        CdRecordParser.CdRecord bit1 = CdRecordParser.parse(hex("0102B2810D00000060"));
        assertTrue(bit1.columns.get(1).bitTrue());
        assertFalse(bit0.columns.get(1).bitTrue());
    }

    private static byte[] hex(String s) {
        byte[] out = new byte[s.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(s.substring(2 * i, 2 * i + 2), 16);
        }
        return out;
    }
}
