package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.meta.TableMeta;

import java.util.List;
import java.util.Map;

/**
 * Full-table batch scanner used by the snapshot phase. Iterates a table in primary-key
 * order: each call returns the next batch of normalized rows (wire format, same as
 * {@link JdbcValueNormalizer}), starting after the cursor tokens of the previous batch.
 *
 * <p>{@code null} cursor = start of table; an empty result = table fully scanned.
 */
public interface SnapshotReader extends AutoCloseable {

    /**
     * @param meta         table to scan
     * @param lastPkWire   cursor tokens of the last row of the previous batch, or null
     * @return the next batch of rows (wire-normalized, keyed by column name); empty
     *         list when the table is exhausted
     */
    List<Map<String, Object>> fetchBatch(TableMeta meta, List<String> lastPkWire) throws Exception;

    @Override
    void close();
}
