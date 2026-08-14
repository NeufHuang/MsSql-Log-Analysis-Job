package com.neuf.mssqllogsync.event;

import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A single change captured from fn_dblog. Field {@code raw} carries the original payload
 * for ops that v1 cannot fully decode (e.g. partial UPDATE).
 */
public class ChangeEvent implements Serializable {
    private static final long serialVersionUID = 1L;

    private OpType op;
    private String schema;
    private String table;
    private String lsn;
    private String tranId;
    private long ts;
    private Map<String, Object> before;
    private Map<String, Object> after;
    /** For UPDATE only: subset of columns that actually changed, with old/new values. */
    private Map<String, ColumnChange> changedColumns;
    private Map<String, Object> raw;
    /**
     * Primary-key values carried with a partial UPDATE event so the downstream EnrichOperator
     * can fetch the current row image. Non-null only on events that still need enrichment.
     */
    private Object[] pkValuesForEnrich;

    /**
     * Primary-key map (column name -> value), populated by the Source / EnrichOperator on a
     * best-effort basis. Used by downstream sinks (Kafka, Doris) for partition key / upsert
     * routing. May be null when PK cannot be determined (e.g. raw partial UPDATE).
     */
    private Map<String, Object> primaryKey;
    /**
     * True when this event was produced by the full-table snapshot (bootstrap) phase
     * rather than the fn_dblog log phase. Surfaces as {@code source.snapshot} in the
     * Debezium envelope so consumers can distinguish initial loads from live changes.
     */
    private boolean snapshot;

    public ChangeEvent() {}

    public static ChangeEvent insert(String schema, String table, String lsn, String tranId, Map<String, Object> after) {
        ChangeEvent e = new ChangeEvent();
        e.op = OpType.INSERT;
        e.schema = schema;
        e.table = table;
        e.lsn = lsn;
        e.tranId = tranId;
        e.ts = System.currentTimeMillis();
        e.after = after;
        return e;
    }

    public static ChangeEvent delete(String schema, String table, String lsn, String tranId, Map<String, Object> before) {
        ChangeEvent e = new ChangeEvent();
        e.op = OpType.DELETE;
        e.schema = schema;
        e.table = table;
        e.lsn = lsn;
        e.tranId = tranId;
        e.ts = System.currentTimeMillis();
        e.before = before;
        return e;
    }

    public static ChangeEvent updateRaw(String schema, String table, String lsn, String tranId, Map<String, Object> raw) {
        ChangeEvent e = new ChangeEvent();
        e.op = OpType.UPDATE;
        e.schema = schema;
        e.table = table;
        e.lsn = lsn;
        e.tranId = tranId;
        e.ts = System.currentTimeMillis();
        e.raw = raw;
        return e;
    }

    /**
     * Build a column-level UPDATE event. {@code changed} is the subset of columns whose
     * old/new values were successfully decoded. {@code raw} is preserved so that downstream
     * still sees the original log payload (offset/hex) for debugging.
     */
    public static ChangeEvent updateColumns(String schema, String table, String lsn, String tranId,
                                            Map<String, ColumnChange> changed,
                                            Map<String, Object> raw) {
        ChangeEvent e = new ChangeEvent();
        e.op = OpType.UPDATE;
        e.schema = schema;
        e.table = table;
        e.lsn = lsn;
        e.tranId = tranId;
        e.ts = System.currentTimeMillis();
        e.changedColumns = changed;
        e.raw = raw;
        return e;
    }

    /**
     * Build a full-image UPDATE event with complete before and after row images.
     * This is the v3 enriched output mode using lazy-fetch.
     *
     * @param before complete row before the change (may be null if old values unavailable)
     * @param after  complete current row image from source DB
     */
    public static ChangeEvent updateFull(String schema, String table, String lsn, String tranId,
                                         Map<String, Object> before, Map<String, Object> after) {
        ChangeEvent e = new ChangeEvent();
        e.op = OpType.UPDATE;
        e.schema = schema;
        e.table = table;
        e.lsn = lsn;
        e.tranId = tranId;
        e.ts = System.currentTimeMillis();
        e.before = before;
        e.after = after;
        return e;
    }

    /**
     * Build a partial UPDATE event that still needs enrichment downstream. The EnrichOperator
     * will pick this up, call RowFetcher with {@code pkValues}, then emit a {@link #updateFull}
     * event (overlaying {@code changed.before} values to reconstruct before-image).
     *
     * @param changed       decoded column-level changes from LOP_MODIFY_ROW (may be null/empty
     *                      for LOP_MODIFY_COLUMNS, in which case before-image will be null)
     * @param raw           original raw payload for fallback output if enrichment fails
     * @param pkValues      PK values extracted from Contents 2, in column_id order
     */
    public static ChangeEvent updateNeedsEnrich(String schema, String table, String lsn, String tranId,
                                                Map<String, ColumnChange> changed,
                                                Map<String, Object> raw,
                                                Object[] pkValues) {
        ChangeEvent e = new ChangeEvent();
        e.op = OpType.UPDATE;
        e.schema = schema;
        e.table = table;
        e.lsn = lsn;
        e.tranId = tranId;
        e.ts = System.currentTimeMillis();
        e.changedColumns = changed;
        e.raw = raw;
        e.pkValuesForEnrich = pkValues;
        return e;
    }

    /** Helper to build an ordered field map. */
    public static Map<String, Object> newRow() {
        return new LinkedHashMap<>();
    }

    public OpType getOp() { return op; }
    public void setOp(OpType op) { this.op = op; }
    public String getSchema() { return schema; }
    public void setSchema(String schema) { this.schema = schema; }
    public String getTable() { return table; }
    public void setTable(String table) { this.table = table; }
    public String getLsn() { return lsn; }
    public void setLsn(String lsn) { this.lsn = lsn; }
    public String getTranId() { return tranId; }
    public void setTranId(String tranId) { this.tranId = tranId; }
    public long getTs() { return ts; }
    public void setTs(long ts) { this.ts = ts; }
    public Map<String, Object> getBefore() { return before; }
    public void setBefore(Map<String, Object> before) { this.before = before; }
    public Map<String, Object> getAfter() { return after; }
    public void setAfter(Map<String, Object> after) { this.after = after; }
    public Map<String, Object> getRaw() { return raw; }
    public void setRaw(Map<String, Object> raw) { this.raw = raw; }
    public Map<String, ColumnChange> getChangedColumns() { return changedColumns; }
    public void setChangedColumns(Map<String, ColumnChange> changedColumns) { this.changedColumns = changedColumns; }
    public Object[] getPkValuesForEnrich() { return pkValuesForEnrich; }
    public void setPkValuesForEnrich(Object[] pkValuesForEnrich) { this.pkValuesForEnrich = pkValuesForEnrich; }
    public Map<String, Object> getPrimaryKey() { return primaryKey; }
    public void setPrimaryKey(Map<String, Object> primaryKey) { this.primaryKey = primaryKey; }
    /** True if this event was emitted by Source as a partial UPDATE awaiting enrichment. */
    public boolean needsEnrich() {
        return op == OpType.UPDATE && pkValuesForEnrich != null && after == null;
    }

    public boolean isSnapshot() { return snapshot; }
    public void setSnapshot(boolean snapshot) { this.snapshot = snapshot; }

    /** Old/new pair for a single changed column. */
    public static class ColumnChange implements Serializable {
        private static final long serialVersionUID = 1L;
        private Object before;
        private Object after;

        public ColumnChange() {}
        public ColumnChange(Object before, Object after) {
            this.before = before;
            this.after = after;
        }
        public Object getBefore() { return before; }
        public void setBefore(Object before) { this.before = before; }
        public Object getAfter() { return after; }
        public void setAfter(Object after) { this.after = after; }
    }
}
