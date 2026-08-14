package com.neuf.mssqllogsync.decode;

import com.neuf.mssqllogsync.event.ChangeEvent;
import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class ModifyRowDecoderTest {

    @Test
    void decodesFullyCoveredChangedFixedColumnsAndSkipsUnchangedBridge() {
        TableMeta meta = table(List.of(
                fixed(1, "A", "int", 56, 0, 4),
                fixed(2, "Bridge", "int", 56, 4, 4),
                fixed(3, "B", "int", 56, 8, 4)
        ));
        byte[] oldBytes = concat(le32(1), le32(100), le32(2));
        byte[] newBytes = concat(le32(3), le32(100), le32(4));

        ModifyRowDecoder.Result result = ModifyRowDecoder.analyze(meta, 4, oldBytes, newBytes);

        assertEquals(2, result.decoded.size());
        assertChange(result.decoded.get("A"), 1, 3);
        assertChange(result.decoded.get("B"), 2, 4);
        assertNull(result.decoded.get("Bridge"));
        assertNull(result.partials);
    }

    @Test
    void recordsPartialColumnsWhenSliceDoesNotCoverWholeColumn() {
        TableMeta meta = table(List.of(fixed(1, "Amount", "money", 60, 0, 8)));

        ModifyRowDecoder.Result result = ModifyRowDecoder.analyze(meta, 6,
                new byte[] {0x01, 0x02}, new byte[] {0x03, 0x04});

        assertNull(result.decoded);
        assertEquals(1, result.partials.size());
        assertEquals("Amount", result.partials.get(0).column);
        assertEquals(2, result.partials.get(0).offsetInColumn);
        assertEquals(2, result.partials.get(0).length);
    }

    @Test
    void returnsEmptyForVariableAreaOnlySlice() {
        TableMeta meta = table(List.of(
                fixed(1, "Id", "int", 56, 0, 4),
                var(2, "Name", "nvarchar", 231, 0)
        ));

        ModifyRowDecoder.Result result = ModifyRowDecoder.analyze(meta, 20,
                new byte[] {0x01}, new byte[] {0x02});

        assertNull(result.decoded);
        assertNull(result.partials);
    }

    private static void assertChange(ChangeEvent.ColumnChange change, Object before, Object after) {
        assertEquals(before, change.getBefore());
        assertEquals(after, change.getAfter());
    }

    private static TableMeta table(List<ColumnMeta> columns) {
        return new TableMeta(1L, 2L, 3L, "dbo", "T", columns);
    }

    private static ColumnMeta fixed(int columnId, String name, String typeName, int systemTypeId,
                                    int fixedOffset, int fixedLength) {
        return new ColumnMeta(columnId, name, systemTypeId, typeName, fixedLength, 0, 0, true,
                true, fixedOffset, fixedLength, -1, columnId - 1, true, null, false);
    }

    private static ColumnMeta var(int columnId, String name, String typeName, int systemTypeId, int varIndex) {
        return new ColumnMeta(columnId, name, systemTypeId, typeName, 100, 0, 0, true,
                false, -1, -1, varIndex, columnId - 1, true, null, false);
    }

    private static byte[] le32(int value) {
        return new byte[] {(byte) value, (byte) (value >>> 8), (byte) (value >>> 16), (byte) (value >>> 24)};
    }

    private static byte[] concat(byte[]... arrays) {
        int len = 0;
        for (byte[] array : arrays) len += array.length;
        byte[] out = new byte[len];
        int pos = 0;
        for (byte[] array : arrays) {
            System.arraycopy(array, 0, out, pos, array.length);
            pos += array.length;
        }
        return out;
    }
}
