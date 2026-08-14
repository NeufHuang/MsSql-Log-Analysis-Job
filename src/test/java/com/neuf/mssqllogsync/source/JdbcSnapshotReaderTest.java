package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.meta.ColumnMeta;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The sharded snapshot SELECT must express "rows strictly after the cursor" for both
 * single-column and composite primary keys, in physical column order. The first batch
 * (no cursor) omits the WHERE predicate so its parameter count matches (TOP only).
 */
class JdbcSnapshotReaderTest {

    private static ColumnMeta col(int id, String name, String typeName, boolean pk) {
        return new ColumnMeta(id, name, 0, typeName,
                8, 18, 0, false,
                true, 0, 8, -1, id - 1,
                true, null, pk);
    }

    @Test
    void singleColumnPkSql() {
        TableMeta meta = new TableMeta(1L, 1L, 1L, "dbo", "Orders",
                Arrays.asList(col(1, "Id", "int", true), col(2, "Code", "nvarchar", false)));
        String sql = JdbcSnapshotReader.buildSelectSql(meta);
        assertEquals("SELECT TOP (?) [Id], [Code] FROM [dbo].[Orders] WITH (NOLOCK) "
                + "WHERE [Id] > ? ORDER BY [Id] ASC", sql);
    }

    @Test
    void compositePkSqlUsesRowValueConstructor() {
        TableMeta meta = new TableMeta(1L, 1L, 1L, "dbo", "Items",
                Arrays.asList(col(1, "A", "int", true), col(2, "B", "nvarchar", true),
                        col(3, "C", "nvarchar", false)));
        String sql = JdbcSnapshotReader.buildSelectSql(meta);
        assertEquals("SELECT TOP (?) [A], [B], [C] FROM [dbo].[Items] WITH (NOLOCK) "
                + "WHERE ([A],[B]) > (?,?) ORDER BY [A], [B] ASC", sql);
    }

    @Test
    void firstBatchSqlOmitsWhereSoParameterCountMatches() {
        TableMeta meta = new TableMeta(1L, 1L, 1L, "dbo", "Orders",
                Arrays.asList(col(1, "Id", "int", true), col(2, "Code", "nvarchar", false)));
        assertEquals("SELECT TOP (?) [Id], [Code] FROM [dbo].[Orders] WITH (NOLOCK) "
                        + "ORDER BY [Id] ASC",
                JdbcSnapshotReader.buildSelectSql(meta, true));
        assertEquals("SELECT TOP (?) [Id], [Code] FROM [dbo].[Orders] WITH (NOLOCK) "
                        + "WHERE [Id] > ? ORDER BY [Id] ASC",
                JdbcSnapshotReader.buildSelectSql(meta, false));
    }

    @Test
    void noPkTableRejected() {
        TableMeta meta = new TableMeta(1L, 1L, 1L, "dbo", "NoPk",
                Arrays.asList(col(1, "Id", "int", false)));
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> JdbcSnapshotReader.buildSelectSql(meta));
        assertTrue(ex.getMessage().contains("dbo.NoPk"));
    }
}
