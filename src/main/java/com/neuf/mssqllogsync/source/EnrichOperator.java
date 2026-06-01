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
 * <p>Failure semantics mirror the previous in-source behaviour: on enrichment failure
 * the event is downgraded to the partial form (changedColumns + raw) instead of being
 * dropped, so the LSN cursor advances and a downstream sink still observes the change.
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

    public EnrichOperator(SyncConfig config) {
        this.config = config;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        schemaCache = new MetaLoader(config.getSource()).load();
        JdbcRowFetcher jdbc = new JdbcRowFetcher(config.getSource());
        rowFetcher = jdbc;

        MetricGroup g = getRuntimeContext().getMetricGroup().addGroup("mssql").addGroup("enrich");
        enrichedCounter = g.counter("enrichedRows");
        enrichFailCounter = g.counter("enrichFail");
        passThroughCounter = g.counter("passThrough");
        connectionRetriesCounter = g.counter("connectionRetries");

        java.util.function.IntConsumer onRetry = attempt -> {
            if (connectionRetriesCounter != null) connectionRetriesCounter.inc();
        };
        jdbc.setRetryCounter(onRetry);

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
        if (meta == null || !meta.hasPrimaryKey()) {
            LOG.warn("EnrichOperator cannot locate meta or PK for {}.{} (lsn={}); passing through partial event",
                    event.getSchema(), event.getTable(), event.getLsn());
            if (enrichFailCounter != null) enrichFailCounter.inc();
            out.collect(downgrade(event));
            return;
        }

        Object[] pk = event.getPkValuesForEnrich();

        if (pk == null || pk.length == 0) {
            LOG.warn("EnrichOperator: null or empty PK values for {}.{} (lsn={}); passing through partial event",
                    event.getSchema(), event.getTable(), event.getLsn());
            if (enrichFailCounter != null) enrichFailCounter.inc();
            out.collect(downgrade(event));
            return;
        }
        Map<String, Object> afterImage;
        try {
            afterImage = rowFetcher.fetchRow(meta, pk);
        } catch (Exception ex) {
            LOG.warn("EnrichOperator fetch failed for {}.{} pk={} lsn={}: {}",
                    event.getSchema(), event.getTable(), pk[0], event.getLsn(), ex.toString());
            if (enrichFailCounter != null) enrichFailCounter.inc();
            out.collect(downgrade(event));
            return;
        }

        if (afterImage == null) {
            // Row was deleted between log event and fetch — downgrade and let sink decide.
            LOG.info("EnrichOperator: row for {}.{} pk={} no longer present at lsn={}, downgrading",
                    event.getSchema(), event.getTable(), pk[0], event.getLsn());
            if (enrichFailCounter != null) enrichFailCounter.inc();
            out.collect(downgrade(event));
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
