package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.meta.TableMeta;

import java.util.Map;

/**
 * Fetches the current full row image from the source database by primary key.
 *
 * <p>This is the "lazy fetch" mechanism used by the v3 Enrich pipeline to supplement
 * partial UPDATE events (LOP_MODIFY_ROW / LOP_MODIFY_COLUMNS) with a complete after-image.
 *
 * <p>Thread-safety: implementations should be safe for single-threaded use within a
 * Flink operator (no concurrent calls expected).
 */
public interface RowFetcher extends AutoCloseable {

    /**
     * Fetches the current row by primary key value(s).
     *
     * @param meta     table metadata (schema, table name, column definitions)
     * @param pkValues primary key values in column_id order (matching {@code meta.getPrimaryKeyColumns()})
     * @return a map of column_name → value for ALL columns, or {@code null} if the row no longer exists
     *         (e.g. deleted between the log event and the fetch)
     * @throws Exception on JDBC or other I/O errors
     */
    Map<String, Object> fetchRow(TableMeta meta, Object[] pkValues) throws Exception;

    /**
     * Closes underlying resources (connections, statements).
     */
    @Override
    void close();
}
