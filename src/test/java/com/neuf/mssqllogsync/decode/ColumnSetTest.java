package com.neuf.mssqllogsync.decode;

import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * COLUMN_SET behaviour, pinned to captured SQL Server 2019 bytes.
 *
 * <p>Fixtures come from container {@code mssql-2019}
 * (SQL Server 2019 RTM-CU32-GDR 15.0.4480.2, Developer), database {@code SparseProbe},
 * table {@code dbo.cs1(id int PK, s_int int SPARSE, s_vc varchar(50) SPARSE,
 * cs xml COLUMN_SET FOR ALL_SPARSE_COLUMNS)} — {@code RowLog Contents 0} of the
 * {@code LOP_INSERT_ROWS} records.
 *
 * <p>The property these tests protect: a COLUMN_SET is a *view* over the sparse columns,
 * not storage. It owns no NCol entry, no fixed bytes and no VarOffsetArray entry. Treating
 * it as if it consumed a slot shifts every later column by one, and (because the "no more
 * NCol slots" check runs before the unsupported check) silently turns its
 * {@code <skip:column_set>} placeholder into {@code null}.
 */
class ColumnSetTest {

    @Test
    void columnSetDoesNotCountTowardNCol() {
        TableMeta meta = cs1Meta();

        // Row carries NCol=1: only `id`. Counting the COLUMN_SET would make this 2 and
        // throw SchemaDriftException on every decoded row.
        assertEquals(1, meta.getColumnCount());
    }

    @Test
    void decodesSparseValuesThroughColumnSetTable() {
        // 3000 0800 01000000 0100 || VarCount 0100, offset 8024, then the sparse vector.
        Map<String, Object> row = RowDecoder.decode(cs1Meta(),
                hex("300008000100000001005E010024800500020002000300100015000700000068656C6C6F"));

        assertEquals(1, row.get("id"));
        assertEquals(7, row.get("s_int"));
        assertEquals("hello", row.get("s_vc"));
    }

    @Test
    void columnSetReportsSkipPlaceholderNotNull() {
        Map<String, Object> row = RowDecoder.decode(cs1Meta(), hex(
                "300008000100000001005E010024800500020002000300100015000700000068656C6C6F"));

        // The contract is a single <skip:reason> placeholder for unsupported columns.
        // Returning null here would look like "this row has no value" and lose the signal.
        assertEquals("<skip:column_set>", row.get("cs"));
    }

    @Test
    void rowWithAllSparseValuesNull() {
        // No variable area at all: the COLUMN_SET is still reported as a placeholder.
        Map<String, Object> row = RowDecoder.decode(cs1Meta(),
                hex("1000080002000000010000"));

        assertEquals(2, row.get("id"));
        assertNull(row.get("s_int"));
        assertNull(row.get("s_vc"));
        assertEquals("<skip:column_set>", row.get("cs"));
    }

    @Test
    void columnSetIsNotMistakenForRowSlot() {
        ColumnMeta cs = cs1Meta().getColumnsPhysical().stream()
                .filter(c -> "cs".equals(c.getName())).findFirst().orElseThrow();

        assertEquals(true, cs.isColumnSet());
        assertEquals(true, cs.hasNoRowSlot());
        assertEquals(false, cs.isSupported());
        // Sparse columns are also slot-less, but they are decoded rather than skipped, so
        // they must NOT be lumped in with the skip-and-ignore kind.
        ColumnMeta sparse = cs1Meta().getColumnsPhysical().stream()
                .filter(c -> "s_int".equals(c.getName())).findFirst().orElseThrow();
        assertEquals(true, sparse.isSparse());
        assertEquals(false, sparse.hasNoRowSlot());
    }

    // ---- fixtures ----

    private static TableMeta cs1Meta() {
        List<ColumnMeta> cols = new ArrayList<>();
        cols.add(new ColumnMeta(1, "id", 56, "int", 4, 0, 0, false,
                true, 0, 4, -1, 0, true, null, true, -1, false));
        cols.add(new ColumnMeta(2, "s_int", 56, "int", 4, 0, 0, true,
                false, -1, -1, -1, 0, true, null, false, -1, true));
        cols.add(new ColumnMeta(3, "s_vc", 167, "varchar", 50, 0, 0, true,
                false, -1, -1, -1, 0, true, null, false, -1, true));
        cols.add(new ColumnMeta(4, "cs", 241, "xml", -1, 0, 0, true,
                false, -1, -1, -1, 3, false, "column_set", false));
        return new TableMeta(1L, 2L, 3L, "dbo", "cs1", cols);
    }

    private static byte[] hex(String s) {
        byte[] out = new byte[s.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(s.substring(2 * i, 2 * i + 2), 16);
        }
        return out;
    }
}
