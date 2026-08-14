package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.config.SyncConfig;
import com.neuf.mssqllogsync.decode.HexUtil;
import com.neuf.mssqllogsync.decode.ModifyRowDecoder;
import com.neuf.mssqllogsync.decode.RowDecoder;
import com.neuf.mssqllogsync.decode.SchemaDriftException;
import com.neuf.mssqllogsync.event.ChangeEvent;
import com.neuf.mssqllogsync.meta.MetaLoader;
import com.neuf.mssqllogsync.meta.SchemaCache;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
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
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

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
    private transient ListState<TransactionTracker.TransactionBuffer> transactionState;
    private transient TransactionTracker transactionTracker;
    private transient ListState<String> snapshotState;
    private transient SnapshotPhase snapshotPhase;
    /** Raw snapshot state JSON restored in initializeState (schema cache loads later in open). */
    private transient String snapshotStateJson;
    private transient SnapshotReader snapshotReader;
    private transient boolean snapshotPending;

    // Resolved at open() time from config; cached for hot path.
    private transient boolean deletePkOnly;
    private transient boolean updateFullImageRequested;
    private transient boolean autoEnrichVarColumns;

    // ---- Flink Metrics (initialised in open) ----
    private transient Counter insertCounter;
    private transient Counter deleteCounter;
    private transient Counter updateDecodedCounter;
    private transient Counter updateRawCounter;
    private transient Counter updatePartialEmittedCounter;
    private transient Counter modifyColumnsCounter;
    private transient Counter undecodableCounter;
    private transient Counter connectionRetriesCounter;
    private transient Counter committedTransactionCounter;
    private transient Counter abortedTransactionCounter;
    private transient Counter transactionBufferOverflowCounter;
    private transient Counter totalRowsDecodedCounter;
    private transient Counter schemaDriftDetectedCounter;
    private transient Counter schemaRefreshSuccessCounter;
    private transient Counter schemaRefreshFailureCounter;
    private transient volatile long lastFetchLatencyMs;
    private transient volatile int lastBatchSize;
    private transient volatile int schemaGeneration;
    private transient volatile long lastEndToEndLatencyMs = -1L;
    /** True when the most recent fetch was capped at batchSize (more rows pending). */
    private transient volatile boolean sourceBatchFull;
    /** Age (ms) of the oldest active buffered transaction; -1 when none. */
    private transient volatile long oldestActiveTransactionAgeMs = -1L;
    private transient Counter snapshotRowsCounter;
    private transient Counter snapshotTablesCompletedCounter;
    private transient volatile boolean snapshotPhaseActive;
    private transient Set<String> ddlTransactions;
    private transient Set<String> truncateTransactions;
    private transient Counter truncateDetectedCounter;

    public FnDblogSource(SyncConfig config) {
        this.config = config;
    }

    /** Stable per-source app-lock name (jdbcUrl hash so distinct sources don't collide). */
    private String singleInstanceLockName() {
        String url = config.getSource().getJdbcUrl();
        int hash = url == null ? 0 : url.hashCode();
        return "mssql-log-sync:" + Integer.toHexString(hash);
    }

    /** Max active transactions before the buffer fails fast (from config). */
    private int maxActiveTransactions() {
        SyncConfig.TransactionBufferConfig tb = config.getSource().getTransactionBuffer();
        return tb == null ? 1000 : tb.getMaxActiveTransactions();
    }

    /** Max buffered events per transaction before the buffer fails fast (from config). */
    private int maxEventsPerTransaction() {
        SyncConfig.TransactionBufferConfig tb = config.getSource().getTransactionBuffer();
        return tb == null ? 10000 : tb.getMaxEventsPerTransaction();
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        ListStateDescriptor<String> desc =
                new ListStateDescriptor<>("fn-dblog-last-lsn", BasicTypeInfo.STRING_TYPE_INFO);
        lsnState = context.getOperatorStateStore().getListState(desc);
        ListStateDescriptor<TransactionTracker.TransactionBuffer> txDesc =
                new ListStateDescriptor<>("fn-dblog-transaction-buffers",
                        TypeInformation.of(TransactionTracker.TransactionBuffer.class));
        transactionState = context.getOperatorStateStore().getListState(txDesc);
        ListStateDescriptor<String> snapDesc =
                new ListStateDescriptor<>("fn-dblog-snapshot-state", BasicTypeInfo.STRING_TYPE_INFO);
        snapshotState = context.getOperatorStateStore().getListState(snapDesc);
        transactionTracker = new TransactionTracker(maxActiveTransactions(), maxEventsPerTransaction());
        if (context.isRestored()) {
            for (String s : lsnState.get()) {
                if (s != null && !s.isEmpty()) {
                    LsnCursor candidate = LsnCursor.of(s);
                    if (lastLsn == null || candidate.compareTo(lastLsn) < 0) {
                        lastLsn = candidate;
                    }
                }
            }
            snapshotStateJson = null;
            for (String s : snapshotState.get()) {
                if (s != null && !s.isEmpty()) snapshotStateJson = s;
            }
            if (snapshotStateJson != null) {
                LOG.info("Restored snapshot phase state ({} bytes)", snapshotStateJson.length());
            }
            if (lastLsn != null) {
                LOG.info("Restored lastLsn from checkpoint (minimum of {} entries): {}", lsnState.get(), lastLsn);
            }
            transactionTracker.restore(toList(transactionState.get()));
            LOG.info("Restored transaction buffers: active={} events={}",
                    transactionTracker.activeTransactions(), transactionTracker.bufferedEvents());
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        lsnState.clear();
        if (lastLsn != null) {
            lsnState.add(lastLsn.value());
        }
        transactionState.clear();
        if (transactionTracker != null) {
            for (TransactionTracker.TransactionBuffer b : transactionTracker.snapshot()) {
                transactionState.add(b);
            }
        }
        snapshotState.clear();
        if (snapshotPhase != null) {
            // Persist BOTH in-progress cursors and the terminal "done" state. Without the
            // done marker a restart after a completed snapshot would treat the empty state
            // as "never ran" and rescan every table.
            snapshotState.add(snapshotPhase.toJson());
        }
    }

    @Override
    public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
        super.open(parameters);
        running = true;
        schemaCache = new MetaLoader(config.getSource()).load();
        ddlTransactions = new HashSet<>();
        truncateTransactions = new HashSet<>();
        if (transactionTracker == null) {
            transactionTracker = new TransactionTracker(maxActiveTransactions(), maxEventsPerTransaction());
        }
        reader = new FnDblogJdbcReader(config.getSource(), schemaCache);
        if (config.getSource().isSingleInstance()) {
            reader.acquireSingleInstanceLock(singleInstanceLockName());
        }
        initSnapshotPhase();
        if (lastLsn == null && !snapshotPending) {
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
    }

    /**
     * Initialise the snapshot (bootstrap) phase when source.snapshot.enabled is true.
     * Restores a persisted cursor (checkpoint) when present; otherwise starts fresh and
     * captures the anchor LSN — the point the log phase will resume from once every
     * configured table has been scanned. The anchor is persisted together with the
     * cursor in one state document, so a restart can never skip the anchor window.
     */
    private void initSnapshotPhase() throws Exception {
        SyncConfig.SnapshotConfig sc = config.getSource().getSnapshot();
        if (sc == null || !sc.isEnabled()) {
            snapshotPending = false;
            return;
        }
        List<TableMeta> tables = new ArrayList<>(schemaCache.all());
        snapshotReader = new JdbcSnapshotReader(config.getSource());
        if (snapshotStateJson != null) {
            snapshotPhase = SnapshotPhase.fromJson(tables, snapshotReader, sc.getPauseMs(), snapshotStateJson);
            LOG.info("Snapshot phase restored: done={} tableIndex={} lastPk={}",
                    snapshotPhase.isDone(), snapshotPhase.getTableIndex(), snapshotPhase.getLastPkWire());
        } else {
            snapshotPhase = new SnapshotPhase(tables, snapshotReader, sc.getPauseMs());
        }
        if (snapshotPhase.isDone()) {
            snapshotPending = false;
            LOG.info("Snapshot phase already completed; log phase resumes from checkpoint LSN");
            return;
        }
        for (TableMeta meta : tables) {
            if (!meta.hasPrimaryKey()) {
                throw new IllegalStateException(
                        "Snapshot requires a primary key on every configured table, but "
                                + meta.fullName() + " has none. Exclude it from source.tables "
                                + "or disable source.snapshot.enabled.");
            }
        }
        if (snapshotPhase.getAnchorLsn() == null) {
            snapshotPhase.setAnchorLsn(reader.currentMaxLsn().value());
            LOG.info("Snapshot phase anchor LSN captured: {}", snapshotPhase.getAnchorLsn());
        }
        snapshotPending = true;
        LOG.info("Snapshot phase pending: {} table(s), anchor={}, pauseMs={}",
                tables.size(), snapshotPhase.getAnchorLsn(), sc.getPauseMs());
    }

    /**
     * Scan every configured table in PK order and emit the current row set as INSERT
     * events (marked snapshot=true). Runs before the log loop; the checkpoint lock
     * brackets each batch's emits + cursor advance so a checkpoint between batches
     * persists a consistent resume point. On completion {@code lastLsn} is set to the
     * anchor, making the log phase replay every change that happened during the scan
     * (duplicates converge via downstream PK upserts).
     */
    private void runSnapshotPhase(SourceContext<ChangeEvent> ctx) throws Exception {
        final Object lock = ctx.getCheckpointLock();
        snapshotPhaseActive = true;
        LOG.info("Snapshot phase started: {} table(s)", snapshotPhase.tables().size());
        while (running && !snapshotPhase.isDone()) {
            TableMeta meta = snapshotPhase.currentTable();
            List<Map<String, Object>> batch = snapshotPhase.nextBatch();
            if (batch == null) {
                break; // all tables scanned
            }
            if (batch.isEmpty()) {
                snapshotPhase.advanceTable();
                if (snapshotTablesCompletedCounter != null) snapshotTablesCompletedCounter.inc();
                LOG.info("Snapshot table {} completed ({} tables remaining)",
                        meta.fullName(), snapshotPhase.tables().size() - snapshotPhase.getTableIndex());
                continue;
            }
            synchronized (lock) {
                for (Map<String, Object> row : batch) {
                    ctx.collect(buildSnapshotEvent(meta, row));
                    if (snapshotRowsCounter != null) snapshotRowsCounter.inc();
                }
                snapshotPhase.advanceCursor(batch);
            }
            snapshotPhase.pause();
        }
        snapshotPhaseActive = false;
        if (!snapshotPhase.isDone()) {
            LOG.warn("Snapshot phase interrupted before completion (running={}); will resume from checkpoint", running);
            return;
        }
        lastLsn = LsnCursor.ofTrusted(snapshotPhase.getAnchorLsn());
        snapshotPending = false;
        LOG.info("Snapshot phase complete: {} table(s) scanned, log phase starts at anchor LSN {}",
                snapshotPhase.tables().size(), lastLsn);
    }

    private ChangeEvent buildSnapshotEvent(TableMeta meta, Map<String, Object> after) {
        ChangeEvent e = ChangeEvent.insert(meta.getSchemaName(), meta.getTableName(),
                snapshotPhase.getAnchorLsn(), null, after);
        e.setPrimaryKey(PkExtractor.fromRowMap(meta, after));
        e.setSnapshot(true);
        return e;
    }

    /** Translate string-mode config into hot-path booleans and warn on unimplemented modes. */
    private void resolveOutputModes() {
        String deleteMode = null;
        String updateMode = null;

        var source = config == null ? null : config.getSource();
        var output = source == null ? null : source.getOutput();
        var deleteCfg = output == null ? null : output.getDelete();
        var updateCfg = output == null ? null : output.getUpdate();

        if (deleteCfg != null) {
            deleteMode = deleteCfg.getMode();
        }
        if (updateCfg != null) {
            updateMode = updateCfg.getMode();
        }

        if (output == null) {
            LOG.error("source.output config is null; using safe defaults (delete=pk-only, update=changed-only)");
        } else {
            if (deleteCfg == null) {
                LOG.error("source.output.delete config is null; defaulting to pk-only");
            }
            if (updateCfg == null) {
                LOG.error("source.output.update config is null; defaulting to changed-only");
            }
        }

        deletePkOnly = !"full-row".equalsIgnoreCase(deleteMode);
        if (deleteMode != null && !"pk-only".equalsIgnoreCase(deleteMode) && !"full-row".equalsIgnoreCase(deleteMode)) {
            LOG.warn("Unknown source.output.delete.mode='{}'; falling back to pk-only", deleteMode);
            deletePkOnly = true;
        }
        updateFullImageRequested = "full-image".equalsIgnoreCase(updateMode);
        if (updateMode != null && !updateFullImageRequested && !"changed-only".equalsIgnoreCase(updateMode)) {
            LOG.warn("Unknown source.output.update.mode='{}'; falling back to changed-only", updateMode);
        }
        autoEnrichVarColumns = updateCfg == null || updateCfg.isAutoEnrichVarColumns();
        LOG.info("Output modes resolved: delete={} update={} autoEnrichVarColumns={}",
                deletePkOnly ? "pk-only" : "full-row",
                updateFullImageRequested ? "full-image" : "changed-only",
                autoEnrichVarColumns);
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
        updatePartialEmittedCounter = g.counter("updateRowsPartialEmitted");
        modifyColumnsCounter  = g.counter("modifyColumnsRaw");
        undecodableCounter    = g.counter("undecodable");
        connectionRetriesCounter = g.counter("connectionRetries");
        committedTransactionCounter = g.counter("committedTransactions");
        abortedTransactionCounter = g.counter("abortedTransactions");
        transactionBufferOverflowCounter = g.counter("transactionBufferOverflow");
        totalRowsDecodedCounter = g.counter("totalRowsDecoded");
        schemaDriftDetectedCounter = g.counter("schemaDriftDetected");
        schemaRefreshSuccessCounter = g.counter("schemaRefreshSuccess");
        schemaRefreshFailureCounter = g.counter("schemaRefreshFailure");
        truncateDetectedCounter = g.counter("truncateDetected");
        snapshotRowsCounter = g.counter("snapshotRows");
        snapshotTablesCompletedCounter = g.counter("snapshotTablesCompleted");
        g.gauge("snapshotPhase", (Gauge<Integer>) () -> snapshotPhaseActive ? 1 : 0);
        g.gauge("lastLsn", (Gauge<String>) () -> lastLsn == null ? "" : lastLsn.value());
        g.gauge("lastFetchLatencyMs", (Gauge<Long>) () -> lastFetchLatencyMs);
        g.gauge("lastBatchSize", (Gauge<Integer>) () -> lastBatchSize);
        g.gauge("endToEndLatencyMs", (Gauge<Long>) () -> lastEndToEndLatencyMs);
        g.gauge("sourceBatchFull", (Gauge<Integer>) () -> sourceBatchFull ? 1 : 0);
        g.gauge("activeTransactions", (Gauge<Integer>) () -> transactionTracker == null ? 0 : transactionTracker.activeTransactions());
        g.gauge("bufferedTransactionEvents", (Gauge<Integer>) () -> transactionTracker == null ? 0 : transactionTracker.bufferedEvents());
        g.gauge("oldestActiveTransactionAgeMs", (Gauge<Long>) () -> oldestActiveTransactionAgeMs);
        g.gauge("schemaGeneration", (Gauge<Integer>) () -> schemaGeneration);
    }

    @Override
    public void run(SourceContext<ChangeEvent> ctx) throws Exception {
        final Object lock = ctx.getCheckpointLock();
        if (snapshotPending) {
            runSnapshotPhase(ctx);
        }
        if (lastLsn == null) {
            // Snapshot phase was interrupted before completion and left no anchor.
            // lastLsn must be non-null for the log phase: fall back to the anchor if
            // captured, else the configured startLsn, else the current max LSN.
            if (snapshotPhase != null && snapshotPhase.getAnchorLsn() != null) {
                lastLsn = LsnCursor.ofTrusted(snapshotPhase.getAnchorLsn());
            } else {
                String configured = config.getSource().getStartLsn();
                lastLsn = (configured != null && !configured.isBlank())
                        ? LsnCursor.of(configured.trim())
                        : reader.currentMaxLsn();
            }
        }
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
            // A fetch capped at batchSize means more log rows are pending below the
            // cursor: the source is still catching up. Zero when caught up (idle).
            sourceBatchFull = !batch.isEmpty()
                    && batch.size() >= config.getSource().getBatchSize();
            // Surface the oldest active buffered transaction's age so operators can
            // alert on long-running (uncommitted) source transactions.
            oldestActiveTransactionAgeMs = transactionTracker.oldestActiveTransactionAgeMs(
                    System.currentTimeMillis());

            if (batch.isEmpty()) {
                sleepInterruptibly(config.getSource().getPollIntervalMs());
                continue;
            }

            for (FnDblogJdbcReader.LogRow row : batch) {
                if (isTransactionControl(row.operation)) {
                    synchronized (lock) {
                        handleTransactionControl(row, ctx);
                        lastLsn = LsnCursor.ofTrusted(row.currentLsn);
                    }
                    continue;
                }

                if (transactionTracker.hasSavepoint(row.transactionId) && isSavepointCompensation(row)) {
                    synchronized (lock) {
                        int dropped = transactionTracker.rollbackToSavepoint(row.transactionId, row.currentLsn);
                        LOG.info("Dropped {} buffered event(s) for savepoint compensation in transaction {} at lsn={}",
                                dropped, row.transactionId, row.currentLsn);
                        lastLsn = LsnCursor.ofTrusted(row.currentLsn);
                    }
                    continue;
                }

                TableMeta meta = schemaCache.findByAllocUnit(row.allocUnitId);
                if (meta == null) {
                    synchronized (lock) {
                        lastLsn = LsnCursor.ofTrusted(row.currentLsn);
                    }
                    continue;
                }
                ChangeEvent event = toEventWithSchemaRefresh(meta, row);
                synchronized (lock) {
                    if (event != null) {
                        try {
                            transactionTracker.buffer(row.transactionId, row.currentLsn, event);
                        } catch (IllegalStateException overflow) {
                            // Fail fast per config, but count it so operators can see
                            // how often the guard trips instead of silently looping.
                            if (transactionBufferOverflowCounter != null) {
                                transactionBufferOverflowCounter.inc();
                            }
                            throw overflow;
                        }
                    } else {
                        if (undecodableCounter != null) undecodableCounter.inc();
                    }
                    // Advance cursor after buffering/drop under the checkpoint lock. Active
                    // transaction buffers are checkpointed alongside the cursor.
                    lastLsn = LsnCursor.ofTrusted(row.currentLsn);
                }
            }
        }
    }

    private void handleTransactionControl(FnDblogJdbcReader.LogRow row, SourceContext<ChangeEvent> ctx) {
        switch (row.operation) {
            case "LOP_BEGIN_XACT":
                transactionTracker.begin(row.transactionId, row.currentLsn, row.transactionName, row.beginTimeMs);
                if (isDdlTransaction(row.transactionName) && row.transactionId != null) {
                    ddlTransactions.add(row.transactionId);
                    LOG.info("Observed DDL transaction {} name={} at lsn={}",
                            row.transactionId, row.transactionName, row.currentLsn);
                }
                if (isTruncateTransaction(row.transactionName) && row.transactionId != null) {
                    truncateTransactions.add(row.transactionId);
                    LOG.warn("Observed TRUNCATE TABLE transaction {} at lsn={} — it produces no per-row DELETE records",
                            row.transactionId, row.currentLsn);
                }
                break;
            case "LOP_PREP_XACT":
                // 2PC prepare is NOT the final outcome: the coordinator later sends
                // COMMIT or ABORT. Keep the buffer until that final record — releasing
                // here would emit uncommitted events if the transaction aborts after
                // prepare (violates the committed-only contract).
                LOG.info("Observed PREP for transaction {} at lsn={}; holding buffer until COMMIT/ABORT",
                        row.transactionId, row.currentLsn);
                break;
            case "LOP_COMMIT_XACT":
                if (ddlTransactions.remove(row.transactionId)) {
                    refreshAllSchemasAfterDdl(row);
                }
                if (truncateTransactions.remove(row.transactionId)) {
                    handleTruncateCommit(row);
                }
                List<ChangeEvent> committed = transactionTracker.commit(row.transactionId);
                for (ChangeEvent event : committed) {
                    recordMetric(event);
                    ctx.collect(event);
                }
                if (!committed.isEmpty()) {
                    if (committedTransactionCounter != null) {
                        committedTransactionCounter.inc();
                    }
                    if (totalRowsDecodedCounter != null) {
                        totalRowsDecodedCounter.inc(committed.size());
                    }
                    // End-to-end latency: time since this transaction committed
                    // ([End Time] on the COMMIT record) until we emitted its events.
                    if (row.endTimeMs > 0) {
                        lastEndToEndLatencyMs = System.currentTimeMillis() - row.endTimeMs;
                    }
                }
                break;
            case "LOP_ABORT_XACT":
                ddlTransactions.remove(row.transactionId);
                truncateTransactions.remove(row.transactionId);
                if (transactionTracker.hasSavepoint(row.transactionId)) {
                    int droppedToSavepoint = transactionTracker.rollbackToSavepoint(row.transactionId, row.currentLsn);
                    LOG.info("Dropped {} buffered event(s) for savepoint rollback in transaction {} at lsn={}",
                            droppedToSavepoint, row.transactionId, row.currentLsn);
                } else {
                    int dropped = transactionTracker.abort(row.transactionId);
                    if (dropped > 0) {
                        LOG.info("Dropped {} buffered event(s) for aborted transaction {} at lsn={}",
                                dropped, row.transactionId, row.currentLsn);
                        if (abortedTransactionCounter != null) abortedTransactionCounter.inc();
                    }
                }
                break;
            case "LOP_MARK_SAVEPOINT":
                transactionTracker.markSavepoint(row.transactionId, row.currentLsn);
                LOG.debug("Observed savepoint marker for transaction {} at lsn={}", row.transactionId, row.currentLsn);
                break;
            default:
                break;
        }
    }

    private void refreshAllSchemasAfterDdl(FnDblogJdbcReader.LogRow row) {
        List<TableMeta> current = new ArrayList<>(schemaCache.all());
        boolean readerNeedsRebuild = false;
        int refreshedCount = 0;
        MetaLoader loader = new MetaLoader(config.getSource());
        BackoffPolicy backoff = newBackoff();
        for (TableMeta meta : current) {
            try {
                TableMeta refreshed = backoff.execute("ddlRefresh " + meta.fullName(),
                        () -> loader.loadTable(meta.fullName()),
                        () -> { /* MetaLoader opens a fresh connection per call */ },
                        attempt -> {
                            if (connectionRetriesCounter != null) connectionRetriesCounter.inc();
                        });
                if (refreshed == null) {
                    LOG.warn("DDL metadata refresh could not resolve {}; keeping previous metadata", meta.fullName());
                    continue;
                }
                schemaCache.replace(refreshed);
                refreshedCount++;
                if (refreshed.getAllocationUnitId() != meta.getAllocationUnitId()) {
                    readerNeedsRebuild = true;
                    LOG.warn("DDL metadata refresh changed allocation unit for {}: {} -> {}",
                            meta.fullName(), meta.getAllocationUnitId(), refreshed.getAllocationUnitId());
                }
                if (refreshed.getColumnCount() != meta.getColumnCount()) {
                    LOG.warn("DDL metadata refresh changed columns for {} at lsn={}: {} -> {}",
                            meta.fullName(), row.currentLsn, meta.getColumnCount(), refreshed.getColumnCount());
                }
            } catch (Exception ex) {
                if (schemaRefreshFailureCounter != null) schemaRefreshFailureCounter.inc();
                throw new IllegalStateException("Failed DDL metadata refresh for " + meta.fullName()
                        + " at lsn=" + row.currentLsn, ex);
            }
        }
        if (refreshedCount > 0) {
            schemaGeneration++;
            if (schemaRefreshSuccessCounter != null) schemaRefreshSuccessCounter.inc(refreshedCount);
            LOG.info("DDL metadata refresh completed at lsn={}: refreshed {} table(s)",
                    row.currentLsn, refreshedCount);
        }
        if (readerNeedsRebuild) {
            try {
                rebuildReader();
            } catch (Exception ex) {
                throw new IllegalStateException("Failed to rebuild fn_dblog reader after DDL metadata refresh", ex);
            }
        }
    }

    private static boolean isDdlTransaction(String transactionName) {
        if (transactionName == null) return false;
        String n = transactionName.toLowerCase(java.util.Locale.ROOT);
        return n.contains("alter table")
                || n.contains("create table")
                || n.contains("drop table")
                || n.contains("create index")
                || n.contains("drop index")
                || n.contains("offline index build")
                || n.contains("online index build");
    }

    private static boolean isTruncateTransaction(String transactionName) {
        if (transactionName == null) return false;
        return transactionName.toLowerCase(java.util.Locale.ROOT).contains("truncate table");
    }

    /**
     * A committed TRUNCATE TABLE produces no per-row DELETE records (the rows are
     * dropped by extent deallocation), so the downstream table would silently keep
     * rows the source removed. Default behaviour is fail-fast: the task fails with a
     * descriptive error (restart strategy replays the same transaction, so the failure
     * is stable until an operator acts). {@code source.onTruncate=skip} explicitly
     * accepts the divergence and continues.
     */
    private void handleTruncateCommit(FnDblogJdbcReader.LogRow row) {
        if (truncateDetectedCounter != null) truncateDetectedCounter.inc();
        String onTruncate = config.getSource().getOnTruncate() == null
                ? "fail" : config.getSource().getOnTruncate().toLowerCase(java.util.Locale.ROOT);
        if ("skip".equals(onTruncate)) {
            LOG.error("TRUNCATE TABLE committed at lsn={} (transaction {}): per-row DELETE events "
                    + "are NOT produced by fn_dblog. The downstream table still holds rows the "
                    + "source removed — continuing because source.onTruncate=skip was explicitly set.",
                    row.currentLsn, row.transactionId);
            return;
        }
        throw new IllegalStateException(
                "TRUNCATE TABLE committed at lsn=" + row.currentLsn + " (transaction " + row.transactionId
                        + "): fn_dblog does not produce per-row DELETE records for TRUNCATE, so the "
                        + "downstream table would silently keep rows the source removed. "
                        + "Reconcile the target table(s) manually (re-truncate / re-run full snapshot), "
                        + "or set source.onTruncate=skip to explicitly accept the divergence.");
    }

    private void recordMetric(ChangeEvent event) {
        if (event == null || event.getOp() == null) return;
        switch (event.getOp()) {
            case INSERT:
                if (insertCounter != null) insertCounter.inc();
                break;
            case DELETE:
                if (deleteCounter != null) deleteCounter.inc();
                break;
            case UPDATE:
                if (event.needsEnrich()) {
                    if (updatePartialEmittedCounter != null) updatePartialEmittedCounter.inc();
                } else if (event.getChangedColumns() != null && !event.getChangedColumns().isEmpty()) {
                    if (updateDecodedCounter != null) updateDecodedCounter.inc();
                } else if (event.getRaw() != null) {
                    if (updateRawCounter != null) updateRawCounter.inc();
                } else {
                    if (modifyColumnsCounter != null) modifyColumnsCounter.inc();
                }
                break;
            default:
                break;
        }
    }

    private static boolean isSavepointCompensation(FnDblogJdbcReader.LogRow row) {
        return row != null
                && "LOP_DELETE_ROWS".equals(row.operation)
                && row.context != null
                && row.context.equals("LCX_MARK_AS_GHOST")
                && (row.rowLogContents0 == null || row.rowLogContents0.length == 0)
                && (row.rowLogContents1 == null || row.rowLogContents1.length == 0);
    }

    private static boolean isTransactionControl(String operation) {
        return "LOP_BEGIN_XACT".equals(operation)
                || "LOP_COMMIT_XACT".equals(operation)
                || "LOP_ABORT_XACT".equals(operation)
                || "LOP_PREP_XACT".equals(operation)
                || "LOP_MARK_SAVEPOINT".equals(operation);
    }

    private static <T> List<T> toList(Iterable<T> values) {
        List<T> out = new ArrayList<>();
        if (values != null) {
            for (T value : values) out.add(value);
        }
        return out;
    }

    private ChangeEvent toEventWithSchemaRefresh(TableMeta meta, FnDblogJdbcReader.LogRow row) {
        try {
            return toEvent(meta, row);
        } catch (SchemaDriftException drift) {
            if (schemaDriftDetectedCounter != null) schemaDriftDetectedCounter.inc();
            TableMeta refreshed = refreshSchema(meta, drift, row);
            try {
                return toEventAfterSchemaRefresh(refreshed, row);
            } catch (SchemaDriftException retryDrift) {
                if (schemaRefreshFailureCounter != null) schemaRefreshFailureCounter.inc();
                throw new IllegalStateException("Schema drift remains after refresh for " + refreshed.fullName()
                        + " at lsn=" + row.currentLsn + ": " + retryDrift.getMessage(), retryDrift);
            }
        }
    }

    private ChangeEvent toEventAfterSchemaRefresh(TableMeta meta, FnDblogJdbcReader.LogRow row) {
        if (row.operation == null) return null;
        switch (row.operation) {
            case "LOP_INSERT_ROWS": {
                Map<String, Object> after = RowDecoder.decodeAllowingTrailingExtraColumns(meta, row.rowLogContents0);
                if (after == null) return null;
                ChangeEvent e = ChangeEvent.insert(meta.getSchemaName(), meta.getTableName(),
                        row.currentLsn, row.transactionId, after);
                e.setPrimaryKey(PkExtractor.fromRowMap(meta, after));
                return e;
            }
            case "LOP_DELETE_ROWS": {
                Map<String, Object> before = deletePkOnly
                        ? RowDecoder.decodePkAllowingTrailingExtraColumns(meta, row.rowLogContents0)
                        : RowDecoder.decodeAllowingTrailingExtraColumns(meta, row.rowLogContents0);
                if (before == null) return null;
                ChangeEvent e = ChangeEvent.delete(meta.getSchemaName(), meta.getTableName(),
                        row.currentLsn, row.transactionId, before);
                e.setPrimaryKey(PkExtractor.fromRowMap(meta, before));
                return e;
            }
            case "LOP_MODIFY_ROW":
                return handleModifyRow(meta, row);
            case "LOP_MODIFY_COLUMNS":
                return handleModifyColumns(meta, row);
            default:
                return null;
        }
    }

    private TableMeta refreshSchema(TableMeta meta, SchemaDriftException drift, FnDblogJdbcReader.LogRow row) {
        try {
            TableMeta refreshed = newBackoff().execute("schemaRefresh " + meta.fullName(),
                    () -> new MetaLoader(config.getSource()).loadTable(meta.fullName()),
                    () -> { /* MetaLoader opens a fresh connection per call */ },
                    attempt -> {
                        if (connectionRetriesCounter != null) connectionRetriesCounter.inc();
                    });
            if (refreshed == null) {
                throw new IllegalStateException("Table no longer resolvable: " + meta.fullName());
            }
            schemaCache.replace(refreshed);
            if (refreshed.getAllocationUnitId() != meta.getAllocationUnitId()) {
                LOG.warn("Schema refresh changed allocation unit for {}: {} -> {}; rebuilding fn_dblog reader",
                        meta.fullName(), meta.getAllocationUnitId(), refreshed.getAllocationUnitId());
                rebuildReader();
            }
            schemaGeneration++;
            if (schemaRefreshSuccessCounter != null) schemaRefreshSuccessCounter.inc();
            LOG.warn("Schema refreshed for {} at lsn={}: columns {} -> {} (row had {})",
                    meta.fullName(), row.currentLsn, meta.getColumnCount(), refreshed.getColumnCount(), drift.getActualColumns());
            return refreshed;
        } catch (Exception ex) {
            if (schemaRefreshFailureCounter != null) schemaRefreshFailureCounter.inc();
            throw new IllegalStateException("Failed to refresh schema for " + meta.fullName()
                    + " at lsn=" + row.currentLsn + ": " + ex.getMessage(), ex);
        }
    }

    /** Backoff policy from source.retry for JDBC calls that previously had no retry. */
    private BackoffPolicy newBackoff() {
        SyncConfig.RetryConfig rc = config.getSource().getRetry();
        return new BackoffPolicy(
                rc.getMaxAttempts(), rc.getInitialDelayMs(), rc.getMaxDelayMs(),
                rc.getBackoffMultiplier(), rc.getJitterRatio());
    }

    private void rebuildReader() throws Exception {
        if (reader != null) {
            reader.close();
        }
        reader = new FnDblogJdbcReader(config.getSource(), schemaCache);
        if (config.getSource().isSingleInstance()) {
            reader.acquireSingleInstanceLock(singleInstanceLockName());
        }
        java.util.function.IntConsumer onRetry = attempt -> {
            if (connectionRetriesCounter != null) connectionRetriesCounter.inc();
        };
        reader.setRetryCounter(onRetry);
    }

    private ChangeEvent toEvent(TableMeta meta, FnDblogJdbcReader.LogRow row) {
        if (row.operation == null) {
            LOG.warn("Null operation at lsn={}; cannot decode event", row.currentLsn);
            return null;
        }
        switch (row.operation) {
            case "LOP_INSERT_ROWS": {
                Map<String, Object> after = RowDecoder.decode(meta, row.rowLogContents0);
                if (after == null) return null;
                ChangeEvent e = ChangeEvent.insert(meta.getSchemaName(), meta.getTableName(),
                        row.currentLsn, row.transactionId, after);
                e.setPrimaryKey(PkExtractor.fromRowMap(meta, after));
                return e;
            }
            case "LOP_DELETE_ROWS": {
                Map<String, Object> before = deletePkOnly
                        ? RowDecoder.decodePk(meta, row.rowLogContents0)
                        : RowDecoder.decode(meta, row.rowLogContents0);
                if (before == null) return null;
                ChangeEvent e = ChangeEvent.delete(meta.getSchemaName(), meta.getTableName(),
                        row.currentLsn, row.transactionId, before);
                e.setPrimaryKey(PkExtractor.fromRowMap(meta, before));
                return e;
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

    /**
     * Whether an UPDATE of this table should be routed through EnrichOperator lazy-fetch.
     * True when full-image mode is on, OR autoEnrichVarColumns is enabled and the table
     * has variable-length columns whose raw slice cannot be fully decoded (the variable
     * area offset table is outside the LOP_MODIFY_ROW slice).
     */
    private boolean shouldEnrichUpdate(TableMeta meta) {
        if (updateFullImageRequested) return true;
        return autoEnrichVarColumns
                && meta.getEnrichPlan() != null
                && meta.getEnrichPlan().updateMayBePartial;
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

        // v3 full-image (or auto-enrich of variable-length columns): emit a partial event
        // for the downstream EnrichOperator to complete by lazy-fetching the row.
        //
        // When the slice leaves partially-covered columns (r.partials), the decoded
        // changedColumns alone cannot represent those columns' new values — emitting
        // them would silently drop part of the UPDATE (e.g. a decimal whose magnitude
        // sits outside the slice). Any PK table in that shape must lazy-fetch instead.
        boolean hasUndecodablePartials = r.partials != null && !r.partials.isEmpty();
        if ((shouldEnrichUpdate(meta) || hasUndecodablePartials) && meta.hasPrimaryKey()) {
            Object[] pk = PkExtractor.extract(meta, row.rowLogContents2);
            if (pk != null) {
                raw.put("schemaColumnCount", meta.getColumnCount());
                ChangeEvent e = ChangeEvent.updateNeedsEnrich(meta.getSchemaName(), meta.getTableName(),
                        row.currentLsn, row.transactionId, r.decoded, raw, pk);
                e.setPrimaryKey(PkExtractor.asMap(meta, pk));
                return e;
            }
            // PK extraction failed — fall through to partial output so the cursor still advances.
            LOG.debug("PkExtractor returned null for {} at lsn={}; emitting partial fallback",
                    meta.fullName(), row.currentLsn);
        }

        // Try to capture PK from contents2 even when not enriching, for downstream Kafka key.
        Map<String, Object> pkMap = meta.hasPrimaryKey()
                ? PkExtractor.asMap(meta, PkExtractor.extract(meta, row.rowLogContents2))
                : null;

        // Fallback: column-level output only. Raw fragments without a decoded column image
        // are not normal CDC events and must not be emitted as UPDATE records.
        if (r.decoded != null && !r.decoded.isEmpty()) {
            ChangeEvent e = ChangeEvent.updateColumns(meta.getSchemaName(), meta.getTableName(),
                    row.currentLsn, row.transactionId, r.decoded, raw);
            e.setPrimaryKey(pkMap);
            return e;
        }
        LOG.warn("Skipping undecodable LOP_MODIFY_ROW for {} at lsn={}: no PK for enrich and no fully decoded columns",
                meta.fullName(), row.currentLsn);
        if (undecodableCounter != null) undecodableCounter.inc();
        return null;
    }

    private ChangeEvent handleModifyColumns(TableMeta meta, FnDblogJdbcReader.LogRow row) {
        Map<String, Object> raw = buildUpdateRaw(row);

        // LOP_MODIFY_COLUMNS carries the new values in its payload, but the v1 decoder
        // cannot map them back to columns. Skipping it would silently drop multi-column
        // UPDATEs on fixed-only tables (the changed-only promise), so ANY table with a
        // primary key routes through EnrichOperator lazy-fetch instead. Latest-state
        // contract makes the current-row read acceptable.
        if (meta.hasPrimaryKey()) {
            Object[] pk = PkExtractor.extract(meta, row.rowLogContents2);
            if (pk != null) {
                raw.put("schemaColumnCount", meta.getColumnCount());
                ChangeEvent e = ChangeEvent.updateNeedsEnrich(meta.getSchemaName(), meta.getTableName(),
                        row.currentLsn, row.transactionId, null, raw, pk);
                e.setPrimaryKey(PkExtractor.asMap(meta, pk));
                return e;
            }
            LOG.debug("PkExtractor returned null for {} at lsn={}; emitting partial fallback",
                    meta.fullName(), row.currentLsn);
        }

        LOG.warn("Skipping undecodable LOP_MODIFY_COLUMNS for {} at lsn={}: no PK for enrich",
                meta.fullName(), row.currentLsn);
        if (undecodableCounter != null) undecodableCounter.inc();
        return null;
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
        if (reader != null) {
            reader.close();
            reader = null;
        }
        if (snapshotReader != null) {
            snapshotReader.close();
            snapshotReader = null;
        }
        super.close();
    }
}
