package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Snapshot cursor tokens must round-trip: wire value -> token (checkpoint string)
 * -> bindable JDBC parameter, for every PK type the snapshot phase can encounter.
 */
class SnapshotPkBinderTest {

    private static ColumnMeta col(int columnId, String typeName, boolean pk) {
        return new ColumnMeta(columnId, "c" + columnId, 0, typeName,
                8, 18, 0, false,
                true, 0, 8, -1, columnId - 1,
                true, null, pk);
    }

    private static TableMeta table(ColumnMeta... pkCols) {
        return new TableMeta(1L, 1L, 1L, "dbo", "T", Arrays.asList(pkCols));
    }

    @Test
    void intTokenRoundTrips() {
        Object jdbc = SnapshotPkBinder.toJdbcValue(col(1, "int", true), "42");
        assertInstanceOf(BigDecimal.class, jdbc);
        assertEquals(new BigDecimal("42"), jdbc);
    }

    @Test
    void decimalTokenRoundTrips() {
        Object jdbc = SnapshotPkBinder.toJdbcValue(col(1, "decimal", true), "12.3400");
        assertInstanceOf(BigDecimal.class, jdbc);
        assertEquals(new BigDecimal("12.3400"), jdbc);
    }

    @Test
    void bitTokenRoundTrips() {
        assertEquals(Boolean.TRUE, SnapshotPkBinder.toJdbcValue(col(1, "bit", true), "true"));
        assertEquals(Boolean.FALSE, SnapshotPkBinder.toJdbcValue(col(1, "bit", true), "false"));
    }

    @Test
    void stringTokenPassesThrough() {
        assertEquals("A-001", SnapshotPkBinder.toJdbcValue(col(1, "nvarchar", true), "A-001"));
        assertEquals("2026-08-13T14:30:00",
                SnapshotPkBinder.toJdbcValue(col(1, "datetime2", true), "2026-08-13T14:30:00"));
        assertEquals("5f8f8d2c-7d2e-4f9a-9a5c-1f6f0a4c2d3a",
                SnapshotPkBinder.toJdbcValue(col(1, "uniqueidentifier", true),
                        "5f8f8d2c-7d2e-4f9a-9a5c-1f6f0a4c2d3a"));
    }

    @Test
    void binaryTokenParsesHex() {
        byte[] out = (byte[]) SnapshotPkBinder.toJdbcValue(col(1, "varbinary", true), "0x0102FF");
        assertArrayEquals(new byte[]{1, 2, (byte) 0xFF}, out);
    }

    @Test
    void emptyBinaryTokenParsesToEmptyArray() {
        byte[] out = (byte[]) SnapshotPkBinder.toJdbcValue(col(1, "varbinary", true), "0x");
        assertArrayEquals(new byte[0], out);
    }

    @Test
    void binaryTokenWithoutPrefixRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> SnapshotPkBinder.toJdbcValue(col(1, "varbinary", true), "0102FF"));
    }

    @Test
    void nullWireValueRejected() {
        assertThrows(IllegalArgumentException.class, () -> SnapshotPkBinder.encode(null));
    }

    @Test
    void toJdbcValuesValidatesTokenCount() {
        TableMeta meta = table(col(1, "int", true), col(2, "nvarchar", true));
        assertNull(SnapshotPkBinder.toJdbcValues(meta, null));
        assertThrows(IllegalArgumentException.class,
                () -> SnapshotPkBinder.toJdbcValues(meta, Collections.singletonList("1")));
    }

    @Test
    void toJdbcValuesKeepsPkColumnIdOrder() {
        TableMeta meta = table(col(2, "nvarchar", true), col(1, "int", true));
        // tokens are generated in getPrimaryKeyColumns() order = column_id order
        List<Object> values = SnapshotPkBinder.toJdbcValues(meta, Arrays.asList("42", "A-001"));
        assertEquals(2, values.size());
        assertEquals(new BigDecimal("42"), values.get(0));
        assertEquals("A-001", values.get(1));
    }
}
