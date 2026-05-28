package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.config.SyncConfig;
import com.neuf.mssqllogsync.decode.HexUtil;
import com.neuf.mssqllogsync.decode.ModifyRowDecoder;
import com.neuf.mssqllogsync.decode.RowDecoder;
import com.neuf.mssqllogsync.event.ChangeEvent;
import com.neuf.mssqllogsync.meta.MetaLoader;
import com.neuf.mssqllogsync.meta.SchemaCache;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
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
    private transient RowFetcher rowFetcher;
    private transient LsnCursor lastLsn;

    private transient ListState<String> lsnState;

    // Resolved at open() time from config; cached for hot path.
    private transient boolean deletePkOnly;
    private transient boolean updateFullImageRequested;

    // ---- Flink Metrics (initialised in open) ----
    private transient Counter insertCounter;
    private transient Counter deleteCounter;
    private transient Counter updateDecodedCounter;
    private transient Counter updateRawCounter;
    private transient Counter updateEnrichedCounter;
    private transient Counter modifyColumnsCounter;
    private transient Counter undecodableCounter;
    private transient Counter enrichFailCounter;
    private transient Counter connectionRetriesCounter;
    private transient volatile long lastFetchLatencyMs;
    private transient volatile int lastBatchSize;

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
        rowFetcher = new JdbcRowFetcher(config.getSource());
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
        resolveOutputModes();
        logEnrichPlans();
        registerMetrics();
        // Wire the retry counter AFTER metrics are registered.
        java.util.function.IntConsumer onRetry = attempt -> {
            if (connectionRetriesCounter != null) connectionRetriesCounter.inc();
        };
        reader.setRetryCounter(onRetry);
        if (rowFetcher instanceof JdbcRowFetcher) {
            ((JdbcRowFetcher) rowFetcher).setRetryCounter(onRetry);
        }
    }

    /** Translate string-mode config into hot-path booleans and warn on unimplemented modes. */
    private void resolveOutputModes() {
        String deleteMode = config.getSource().getOutput().getDelete().getMode();
        deletePkOnly = !"full-row".equalsIgnoreCase(deleteMode);
        if (!"pk-only".equalsIgnoreCase(deleteMode) && !"full-row".equalsIgnoreCase(deleteMode)) {
            LOG.warn("Unknown source.output.delete.mode='{}'; falling back to pk-only", deleteMode);
            deletePkOnly = true;
        }
        String updateMode = config.getSource().getOutput().getUpdate().getMode();
        updateFullImageRequested = "full-image".equalsIgnoreCase(updateMode);
        if (!updateFullImageRequested && !"changed-only".equalsIgnoreCase(updateMode)) {
            LOG.warn("Unknown source.output.update.mode='{}'; falling back to changed-only", updateMode);
        }
        LOG.info("Output modes resolved: delete={} update={}",
                deletePkOnly ? "pk-only" : "full-row",
                updateFullImageRequested ? "full-image" : "changed-only");
    }

    /** One-line per-table summary so operators can see what enrich would be needed. */
    private void logEnrichPlans() {
        for (TableMeta meta : schemaCache.all()) {
            TableMeta.EnrichPlan p = meta.getEnrichPlan();
            String pk = meta.hasPrimaryKey()
                    ? meta.getPrimaryKeyColumns().stream().map(c -> c.getName()).reduce((a, b) -> a + "," + b).orElse("")
                    : "<none>";
            LOG.info("EnrichDecision table={} pk=[{}] hasVar={} hasUnsupported={} updateMayBePartial={}",
                    meta.fullName(), pk, p.hasVariableColumns, p.hasUnsupportedColumns, p.updateMayBePartial);
        }
    }

    private void registerMetrics() {
        MetricGroup g = getRuntimeContext().getMetricGroup().addGroup("mssql").addGroup("fnDblog");
        insertCounter         = g.counter("insertRows");
        deleteCounter         = g.counter("deleteRows");
        updateDecodedCounter  = g.counter("updateRowsDecoded");
        updateRawCounter      = g.counter("updateRowsRaw");
        updateEnrichedCounter = g.counter("updateRowsEnriched");
        modifyColumnsCounter  = g.counter("modifyColumnsRaw");
        undecodableCounter    = g.counter("undecodable");
        enrichFailCounter     = g.counter("enrichFail");
        connectionRetriesCounter = g.counter("connectionRetries");
        g.gauge("lastLsn", (Gauge<String>) () -> lastLsn == null ? "" : lastLsn.value());
        g.gauge("lastFetchLatencyMs", (Gauge<Long>) () -> lastFetchLatencyMs);
        g.gauge("lastBatchSize", (Gauge<Integer>) () -> lastBatchSize);
    }

    @Override
    public void run(SourceContext<ChangeEvent> ctx) throws Exception {
        final Object lock = ctx.getCheckpointLock();
        while (running) {
            List<FnDblogJdbcReader.LogRow> batch;
            long fetchStart = System.nanoTime();
            try {
                batch = reader.fetchSince(lastLsn);
            } catch (Exception ex) {
                LOG.error("fn_dblog fetch failed, will retry after sleep: {}", ex.toString());
                sleepInterruptibly(config.getSource().getPollIntervalMs());
                continue;
            }
            lastFetchLatencyMs = (System.nanoTime() - fetchStart) / 1_000_000L;
            lastBatchSize = batch.size();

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
                    recordMetric(row, event);
                    synchronized (lock) {
                        ctx.collect(event);
                        // advance cursor inside the lock so that on snapshot it is consistent
                        lastLsn = LsnCursor.ofTrusted(row.currentLsn);
                    }
                } else {
                    if (undecodableCounter != null) undecodableCounter.inc();
                    // still advance LSN to avoid getting stuck on undecodable rows
                    synchronized (lock) {
                        lastLsn = LsnCursor.ofTrusted(row.currentLsn);
                    }
                }
            }
        }
    }

    private void recordMetric(FnDblogJdbcReader.LogRow row, ChangeEvent event) {
        switch (row.operation) {
            case "LOP_INSERT_ROWS":
                if (insertCounter != null) insertCounter.inc();
                break;
            case "LOP_DELETE_ROWS":
                if (deleteCounter != null) deleteCounter.inc();
                break;
            case "LOP_MODIFY_ROW":
                if (event.getAfter() != null) {
                    // enriched full-image (counted separately)
                } else if (event.getChangedColumns() != null && !event.getChangedColumns().isEmpty()) {
                    if (updateDecodedCounter != null) updateDecodedCounter.inc();
                } else {
                    if (updateRawCounter != null) updateRawCounter.inc();
                }
                break;
            case "LOP_MODIFY_COLUMNS":
                if (event.getAfter() != null) {
                    // enriched
                } else {
                    if (modifyColumnsCounter != null) modifyColumnsCounter.inc();
                }
                break;
            default:
                break;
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
                Map<String, Object> before = deletePkOnly
                        ? RowDecoder.decodePk(meta, row.rowLogContents0)
                        : RowDecoder.decode(meta, row.rowLogContents0);
                if (before == null) return null;
                return ChangeEvent.delete(meta.getSchemaName(), meta.getTableName(),
                        row.currentLsn, row.transactionId, before);
            }
            case "LOP_MODIFY_ROW": {
                return handleModifyRow(meta, row);
            }
            case "LOP_MODIFY_COLUMNS": {
                return handleModifyColumns(meta, row);
            }
            default:
                return null;
        }
    }

    private ChangeEvent handleModifyRow(TableMeta meta, FnDblogJdbcReader.LogRow row) {
        ModifyRowDecoder.Result r = ModifyRowDecoder.analyze(
                meta, row.offsetInRow, row.rowLogContents0, row.rowLogContents1);
        Map<String, Object> raw = buildUpdateRaw(row);

        // Expose partial column info for debugging
        if (r.partials != null && !r.partials.isEmpty()) {
            List<Map<String, Object>> arr = new ArrayList<>(r.partials.size());
            for (ModifyRowDecoder.PartialColumn p : r.partials) {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("column", p.column);
                m.put("offsetInColumn", p.offsetInColumn);
                m.put("length", p.length);
                arr.add(m);
            }
            raw.put("partialColumns", arr);
        }

        // v3 full-image enrichment: fetch current row from DB when configured
        if (updateFullImageRequested && meta.hasPrimaryKey()) {
            Map<String, Object> afterImage = enrichAfterImage(meta, row.rowLogContents2);
            if (afterImage != null) {
                // Build before from after + decoded column old values
                Map<String, Object> beforeImage = buildBeforeImage(afterImage, r.decoded);
                if (updateEnrichedCounter != null) updateEnrichedCounter.inc();
                return ChangeEvent.updateFull(meta.getSchemaName(), meta.getTableName(),
                        row.currentLsn, row.transactionId, beforeImage, afterImage);
            }
            // Enrichment failed — fall through to partial output
            if (enrichFailCounter != null) enrichFailCounter.inc();
        }

        // Fallback: column-level or raw output
        if (r.decoded != null && !r.decoded.isEmpty()) {
            return ChangeEvent.updateColumns(meta.getSchemaName(), meta.getTableName(),
                    row.currentLsn, row.transactionId, r.decoded, raw);
        }
        return ChangeEvent.updateRaw(meta.getSchemaName(), meta.getTableName(),
                row.currentLsn, row.transactionId, raw);
    }

    private ChangeEvent handleModifyColumns(TableMeta meta, FnDblogJdbcReader.LogRow row) {
        Map<String, Object> raw = buildUpdateRaw(row);

        // v3 full-image enrichment for LOP_MODIFY_COLUMNS
        if (updateFullImageRequested && meta.hasPrimaryKey()) {
            Map<String, Object> afterImage = enrichAfterImage(meta, row.rowLogContents2);
            if (afterImage != null) {
                if (updateEnrichedCounter != null) updateEnrichedCounter.inc();
                // LOP_MODIFY_COLUMNS doesn't give us decoded old values,
                // so before=null signals "unknown before" to downstream
                return ChangeEvent.updateFull(meta.getSchemaName(), meta.getTableName(),
                        row.currentLsn, row.transactionId, null, afterImage);
            }
            if (enrichFailCounter != null) enrichFailCounter.inc();
        }

        return ChangeEvent.updateRaw(meta.getSchemaName(), meta.getTableName(),
                row.currentLsn, row.transactionId, raw);
    }

    /**
     * Extracts PK from Contents 2 and fetches the current row from the source table.
     */
    private Map<String, Object> enrichAfterImage(TableMeta meta, byte[] contents2) {
        Object[] pkValues = PkExtractor.extract(meta, contents2);
        if (pkValues == null) {
            LOG.debug("Cannot extract PK from Contents2 for table={}", meta.fullName());
            return null;
        }
        try {
            return rowFetcher.fetchRow(meta, pkValues);
        } catch (Exception ex) {
            LOG.warn("RowFetcher failed for table={} pk={}: {}", meta.fullName(), pkValues[0], ex.toString());
            return null;
        }
    }

    /**
     * Builds a before-image by taking the current after-image and overlaying old values
     * from the decoded column changes.
     */
    private static Map<String, Object> buildBeforeImage(
            Map<String, Object> afterImage, Map<String, ChangeEvent.ColumnChange> decoded) {
        if (afterImage == null) return null;
        Map<String, Object> before = new LinkedHashMap<>(afterImage);
        if (decoded != null) {
            for (Map.Entry<String, ChangeEvent.ColumnChange> e : decoded.entrySet()) {
                before.put(e.getKey(), e.getValue().getBefore());
            }
        }
        return before;
    }

    private static Map<String, Object> buildUpdateRaw(FnDblogJdbcReader.LogRow row) {
        Map<String, Object> raw = new LinkedHashMap<>();
        raw.put("operation", row.operation);
        raw.put("context", row.context);
        raw.put("allocUnitId", row.allocUnitId);
        raw.put("offsetInRow", row.offsetInRow);
        raw.put("rowLogLength", row.rowLogLength);
        raw.put("oldHex", HexUtil.toHex(row.rowLogContents0));
        raw.put("newHex", HexUtil.toHex(row.rowLogContents1));
        if (row.rowLogContents2 != null && row.rowLogContents2.length > 0) {
            raw.put("contents2Hex", HexUtil.toHex(row.rowLogContents2));
        }
        if (row.rowLogContents3 != null && row.rowLogContents3.length > 0) {
            raw.put("contents3Hex", HexUtil.toHex(row.rowLogContents3));
        }
        return raw;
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
        if (rowFetcher != null) {
            rowFetcher.close();
            rowFetcher = null;
        }
        if (reader != null) {
            reader.close();
            reader = null;
        }
        super.close();
    }
}
