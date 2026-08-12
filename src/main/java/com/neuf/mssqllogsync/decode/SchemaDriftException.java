package com.neuf.mssqllogsync.decode;

/**
 * Raised when a row's physical column count no longer matches cached table metadata.
 */
public class SchemaDriftException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private final String tableName;
    private final int expectedColumns;
    private final int actualColumns;

    public SchemaDriftException(String tableName, int expectedColumns, int actualColumns) {
        super("Schema drift detected for " + tableName + ": row has " + actualColumns
                + " cols but cached metadata has " + expectedColumns);
        this.tableName = tableName;
        this.expectedColumns = expectedColumns;
        this.actualColumns = actualColumns;
    }

    public String getTableName() {
        return tableName;
    }

    public int getExpectedColumns() {
        return expectedColumns;
    }

    public int getActualColumns() {
        return actualColumns;
    }
}
