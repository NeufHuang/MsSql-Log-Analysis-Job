package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.config.SyncConfig;
import com.neuf.mssqllogsync.decode.HexUtil;
import com.neuf.mssqllogsync.decode.RowDecoder;
import com.neuf.mssqllogsync.event.ChangeEvent;
import com.neuf.mssqllogsync.meta.MetaLoader;
import com.neuf.mssqllogsync.meta.SchemaCache;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Single-parallel Flink source that polls sys.fn_dblog on the read-only secondary
 * and emits decoded {@link ChangeEvent}s. State stores the last processed LSN so
 * the job can resume after restart from checkpoint.
 */
public class FnDblogSource extends RichSourceFunction<ChangeEvent> implements CheckpointedFunction {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(FnDblogSource.class);

    private final SyncConfig config;

    private transient volatile boolean running;
    private transient SchemaCache schemaCache;
    private transient FnDblogJdbcReader reader;
    private transient LsnCursor lastLsn;

    private transient ListState<String> lsnState;

    public FnDblogSource(SyncConfig config) {
        this.config = config;
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        ListStateDescriptor<String> desc =
                new ListStateDescriptor<>("fn-dblog-last-lsn", BasicTypeInfo.STRING_TYPE_INFO);
        lsnState = context.getOperatorStateStore().getListState(desc);
        if (context.isRestored()) {
            for (String s : lsnState.get()) {
                if (s != null && !s.isEmpty()) {
                    lastLsn = LsnCursor.of(s);
                    LOG.info("Restored lastLsn from checkpoint: {}", lastLsn);
                }
            }
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        lsnState.clear();
        if (lastLsn != null) {
            lsnState.add(lastLsn.value());
        }
    }

    @Override
    public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
        super.open(parameters);
        running = true;
        schemaCache = new MetaLoader(config.getSource()).load();
        reader = new FnDblogJdbcReader(config.getSource(), schemaCache);
        if (lastLsn == null) {
            String configured = config.getSource().getStartLsn();
            if (configured != null && !configured.isBlank()) {
                lastLsn = LsnCursor.of(configured.trim());
                LOG.info("Starting from configured startLsn={}", lastLsn);
            } else {
                lastLsn = reader.currentMaxLsn();
                LOG.info("Starting from current max LSN={}", lastLsn);
            }
        }
    }

    @Override
    public void run(SourceContext<ChangeEvent> ctx) throws Exception {
        final Object lock = ctx.getCheckpointLock();
        while (running) {
            List<FnDblogJdbcReader.LogRow> batch;
            try {
                batch = reader.fetchSince(lastLsn);
            } catch (Exception ex) {
                LOG.error("fn_dblog fetch failed, will retry after sleep: {}", ex.toString());
                sleepInterruptibly(config.getSource().getPollIntervalMs());
                continue;
            }

            if (batch.isEmpty()) {
                sleepInterruptibly(config.getSource().getPollIntervalMs());
                continue;
            }

            for (FnDblogJdbcReader.LogRow row : batch) {
                TableMeta meta = schemaCache.findByAllocUnit(row.allocUnitId);
                if (meta == null) {
                    // shouldn't happen because the SQL filters by allocUnit, but be safe
                    continue;
                }
                ChangeEvent event = toEvent(meta, row);
                if (event != null) {
                    synchronized (lock) {
                        ctx.collect(event);
                        // advance cursor inside the lock so that on snapshot it is consistent
                        lastLsn = LsnCursor.ofTrusted(row.currentLsn);
                    }
                } else {
                    // still advance LSN to avoid getting stuck on undecodable rows
                    synchronized (lock) {
                        lastLsn = LsnCursor.ofTrusted(row.currentLsn);
                    }
                }
            }
        }
    }

    private ChangeEvent toEvent(TableMeta meta, FnDblogJdbcReader.LogRow row) {
        switch (row.operation) {
            case "LOP_INSERT_ROWS": {
                Map<String, Object> after = RowDecoder.decode(meta, row.rowLogContents0);
                if (after == null) return null;
                return ChangeEvent.insert(meta.getSchemaName(), meta.getTableName(),
                        row.currentLsn, row.transactionId, after);
            }
            case "LOP_DELETE_ROWS": {
                Map<String, Object> before = RowDecoder.decode(meta, row.rowLogContents0);
                if (before == null) return null;
                return ChangeEvent.delete(meta.getSchemaName(), meta.getTableName(),
                        row.currentLsn, row.transactionId, before);
            }
            case "LOP_MODIFY_ROW":
            case "LOP_MODIFY_COLUMNS": {
                Map<String, Object> raw = new LinkedHashMap<>();
                raw.put("operation", row.operation);
                raw.put("context", row.context);
                raw.put("allocUnitId", row.allocUnitId);
                raw.put("offsetInRow", row.offsetInRow);
                raw.put("rowLogLength", row.rowLogLength);
                raw.put("oldHex", HexUtil.toHex(row.rowLogContents0));
                raw.put("newHex", HexUtil.toHex(row.rowLogContents1));
                return ChangeEvent.updateRaw(meta.getSchemaName(), meta.getTableName(),
                        row.currentLsn, row.transactionId, raw);
            }
            default:
                return null;
        }
    }

    private void sleepInterruptibly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            running = false;
        }
    }

    @Override
    public void cancel() {
        running = false;
    }

    @Override
    public void close() throws Exception {
        if (reader != null) {
            reader.close();
            reader = null;
        }
        super.close();
    }
}
