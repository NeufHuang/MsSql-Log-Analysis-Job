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
    private Map<String, Object> raw;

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
}
