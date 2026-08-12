package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.config.SyncConfig;
import com.neuf.mssqllogsync.event.ChangeEvent;
import com.neuf.mssqllogsync.meta.MetaLoader;
import com.neuf.mssqllogsync.meta.SchemaCache;
import com.neuf.mssqllogsync.meta.TableMeta;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Stateless per-record enrichment stage that turns partial UPDATE events emitted by
 * {@link FnDblogSource} (carrying only PK values) into full-image events by querying
 * the source DB through {@link RowFetcher}.
 *
 * <p>Deployed downstream of {@code keyBy(schema.table)} so each task owns a disjoint
 * set of tables. Multiple tasks fan out lazy-fetch concurrency without breaking
 * per-table ordering. INSERT / DELETE events and pre-decoded UPDATE events
 * (changed-only mode) are passed through untouched.
 *
 * <p>For warehouse latest-state synchronization, a missing current row means a later
 * DELETE likely already represents the final dataset state. Such UPDATEs are skipped
 * instead of being downgraded into raw-only normal CDC events.
 */
public class EnrichOperator extends RichFlatMapFunction<ChangeEvent, ChangeEvent> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(EnrichOperator.class);

    private final SyncConfig config;

    private transient SchemaCache schemaCache;
    private transient RowFetcher rowFetcher;

    private transient Counter enrichedCounter;
    private transient Counter enrichFailCounter;
    private transient Counter passThroughCounter;
    private transient Counter connectionRetriesCounter;
    private transient Counter missingRowSkippedCounter;

    public EnrichOperator(SyncConfig config) {
        this.config = config;
    }

    EnrichOperator(SyncConfig config, SchemaCache schemaCache, RowFetcher rowFetcher) {
        this.config = config;
        this.schemaCache = schemaCache;
        this.rowFetcher = rowFetcher;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        if (schemaCache == null) {
            schemaCache = new MetaLoader(config.getSource()).load();
        }
        JdbcRowFetcher jdbc = null;
        if (rowFetcher == null) {
            jdbc = new JdbcRowFetcher(config.getSource());
            rowFetcher = jdbc;
        } else if (rowFetcher instanceof JdbcRowFetcher) {
            jdbc = (JdbcRowFetcher) rowFetcher;
        }

        MetricGroup g = getRuntimeContext().getMetricGroup().addGroup("mssql").addGroup("enrich");
        enrichedCounter = g.counter("enrichedRows");
        enrichFailCounter = g.counter("enrichFail");
        passThroughCounter = g.counter("passThrough");
        connectionRetriesCounter = g.counter("connectionRetries");
        missingRowSkippedCounter = g.counter("missingRowSkipped");

        java.util.function.IntConsumer onRetry = attempt -> {
            if (connectionRetriesCounter != null) connectionRetriesCounter.inc();
        };
        if (jdbc != null) {
            jdbc.setRetryCounter(onRetry);
        }

        int subtask = getRuntimeContext().getIndexOfThisSubtask();
        int parallelism = getRuntimeContext().getNumberOfParallelSubtasks();
        LOG.info("EnrichOperator[{}/{}] opened with {} table(s) cached",
                subtask, parallelism, schemaCache.all().size());
    }

    @Override
    public void flatMap(ChangeEvent event, Collector<ChangeEvent> out) {
        if (event == null) return;

        if (!event.needsEnrich()) {
            if (passThroughCounter != null) passThroughCounter.inc();
            out.collect(event);
            return;
        }

        TableMeta meta = schemaCache.findByFullName(event.getSchema(), event.getTable());
        meta = refreshStaleMeta(meta, event);
        if (meta == null || !meta.hasPrimaryKey()) {
            LOG.warn("EnrichOperator cannot locate meta or PK for {}.{} (lsn={}); skipping UPDATE in latest-state mode",
                    event.getSchema(), event.getTable(), event.getLsn());
            if (enrichFailCounter != null) enrichFailCounter.inc();
            return;
        }

        Object[] pk = event.getPkValuesForEnrich();

        if (pk == null || pk.length == 0) {
            LOG.warn("EnrichOperator: null or empty PK values for {}.{} (lsn={}); skipping UPDATE in latest-state mode",
                    event.getSchema(), event.getTable(), event.getLsn());
            if (enrichFailCounter != null) enrichFailCounter.inc();
            return;
        }
        Map<String, Object> afterImage;
        // Lazy fetch reads the current table state, not the event-time row image. It
        // remains unsafe for strict before/after UPDATE semantics until replaced by
        // log-based reconstruction or an explicit unsupported/dead-letter path.
        try {
            afterImage = rowFetcher.fetchRow(meta, pk);
        } catch (Exception ex) {
            LOG.warn("EnrichOperator fetch failed for {}.{} pk={} lsn={}: {}; failing task instead of emitting raw-only UPDATE",
                    event.getSchema(), event.getTable(), pk[0], event.getLsn(), ex.toString());
            if (enrichFailCounter != null) enrichFailCounter.inc();
            throw new IllegalStateException("Failed to fetch latest-state row for "
                    + event.getSchema() + "." + event.getTable() + " at lsn=" + event.getLsn(), ex);
        }

        if (afterImage == null) {
            // Latest-state mode: a later DELETE already represents the final target state.
            // Do not emit raw-only UPDATE fragments as normal warehouse change events.
            LOG.info("EnrichOperator: row for {}.{} pk={} no longer present at lsn={}, skipping UPDATE in latest-state mode",
                    event.getSchema(), event.getTable(), pk[0], event.getLsn());
            if (enrichFailCounter != null) enrichFailCounter.inc();
            if (missingRowSkippedCounter != null) missingRowSkippedCounter.inc();
            return;
        }

        Map<String, Object> beforeImage = buildBeforeImage(afterImage, event.getChangedColumns());
        ChangeEvent enriched = ChangeEvent.updateFull(event.getSchema(), event.getTable(),
                event.getLsn(), event.getTranId(), beforeImage, afterImage);
        // Preserve PK on the enriched event (incoming partial event already carried it,
        // but updateFull(...) is a fresh instance).
        enriched.setPrimaryKey(event.getPrimaryKey() != null
                ? event.getPrimaryKey()
                : PkExtractor.fromRowMap(meta, afterImage));
        if (enrichedCounter != null) enrichedCounter.inc();
        out.collect(enriched);
    }

    private TableMeta refreshStaleMeta(TableMeta meta, ChangeEvent event) {
        Object count = event.getRaw() == null ? null : event.getRaw().get("schemaColumnCount");
        if (!(count instanceof Number)) return meta;
        int sourceColumnCount = ((Number) count).intValue();
        if (meta != null && meta.getColumnCount() == sourceColumnCount) return meta;
        try {
            TableMeta refreshed = new MetaLoader(config.getSource()).loadTable(event.getSchema() + "." + event.getTable());
            if (refreshed != null) {
                schemaCache.replace(refreshed);
                if (rowFetcher instanceof JdbcRowFetcher) {
                    ((JdbcRowFetcher) rowFetcher).invalidateTable(refreshed.fullName());
                }
                LOG.warn("EnrichOperator refreshed schema for {}.{}: columns {} -> {}",
                        event.getSchema(), event.getTable(), meta == null ? -1 : meta.getColumnCount(), refreshed.getColumnCount());
                return refreshed;
            }
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to refresh enrich metadata for "
                    + event.getSchema() + "." + event.getTable() + " at lsn=" + event.getLsn(), ex);
        }
        return meta;
    }

    /**
     * Convert a partial enrich-bound event back into the same shape the v2.x path emitted
     * (column-level if decoded values exist, else raw). Used when enrichment cannot succeed.
     */
    private static ChangeEvent downgrade(ChangeEvent event) {
        Map<String, ChangeEvent.ColumnChange> decoded = event.getChangedColumns();
        Map<String, Object> raw = event.getRaw();
        ChangeEvent out;
        if (decoded != null && !decoded.isEmpty()) {
            out = ChangeEvent.updateColumns(event.getSchema(), event.getTable(),
                    event.getLsn(), event.getTranId(), decoded, raw);
        } else {
            out = ChangeEvent.updateRaw(event.getSchema(), event.getTable(),
                    event.getLsn(), event.getTranId(), raw);
        }
        out.setPrimaryKey(event.getPrimaryKey());
        return out;
    }

    /**
     * Reconstruct the before-image by overlaying decoded old column values on top of the
     * current row image. For LOP_MODIFY_COLUMNS (no decoded values) this returns null,
     * matching the previous source behaviour.
     */
    private static Map<String, Object> buildBeforeImage(
            Map<String, Object> afterImage, Map<String, ChangeEvent.ColumnChange> decoded) {
        if (afterImage == null) return null;
        if (decoded == null || decoded.isEmpty()) return null;
        Map<String, Object> before = new LinkedHashMap<>(afterImage);
        for (Map.Entry<String, ChangeEvent.ColumnChange> e : decoded.entrySet()) {
            before.put(e.getKey(), e.getValue().getBefore());
        }
        return before;
    }

    @Override
    public void close() throws Exception {
        if (rowFetcher != null) {
            rowFetcher.close();
            rowFetcher = null;
        }
        super.close();
    }
}
