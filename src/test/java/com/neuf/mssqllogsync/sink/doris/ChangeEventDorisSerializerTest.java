package com.neuf.mssqllogsync.sink.doris;

import com.neuf.mssqllogsync.config.SyncConfig;
import com.neuf.mssqllogsync.event.ChangeEvent;
import org.apache.doris.flink.cfg.DorisOptions;
import org.apache.doris.flink.sink.writer.serializer.DorisRecord;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ChangeEventDorisSerializerTest {

    private static SyncConfig.DorisSinkConfig singleTableCfg() {
        SyncConfig.DorisSinkConfig cfg = new SyncConfig.DorisSinkConfig();
        cfg.setTableIdentifier("ods.orders");
        cfg.setMultiTable(false);
        return cfg;
    }

    private static SyncConfig.DorisSinkConfig multiTableCfg() {
        SyncConfig.DorisSinkConfig cfg = new SyncConfig.DorisSinkConfig();
        cfg.setTableIdentifier("ods.orders");
        cfg.setMultiTable(true);
        SyncConfig.DorisSchemaSyncConfig sync = new SyncConfig.DorisSchemaSyncConfig();
        sync.setDatabase("ods");
        cfg.setSchemaSync(sync);
        return cfg;
    }

    private static ChangeEvent insertEvent(String table, int id) {
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("Id", id);
        after.put("Name", "row-" + id);
        return ChangeEvent.insert("dbo", table, "00000001:00000000:0001", "tx1", after);
    }

    private static DorisRecord serialize(ChangeEvent event, SyncConfig.DorisSinkConfig cfg) {
        DorisOptions options = DorisOptions.builder()
                .setFenodes("127.0.0.1:8030")
                .setUsername("root")
                .setPassword("")
                .setTableIdentifier(cfg.getTableIdentifier())
                .build();
        return new ChangeEventDorisSerializer(cfg, options).serialize(event);
    }

    @Test
    void singleTableModeRoutesEverythingToConfiguredTable() {
        DorisRecord r1 = serialize(insertEvent("Orders", 1), singleTableCfg());
        DorisRecord r2 = serialize(insertEvent("OrderItems", 2), singleTableCfg());

        assertEquals("ods.orders", r1.getTableIdentifier());
        assertEquals("ods.orders", r2.getTableIdentifier());
    }

    @Test
    void multiTableModeRoutesByEventTable() {
        DorisRecord r1 = serialize(insertEvent("Orders", 1), multiTableCfg());
        DorisRecord r2 = serialize(insertEvent("OrderItems", 2), multiTableCfg());

        assertEquals("ods.Orders", r1.getTableIdentifier());
        assertEquals("ods.OrderItems", r2.getTableIdentifier());
    }

    @Test
    void multiTableTargetDatabasePrefersSchemaSyncDatabase() {
        SyncConfig.DorisSinkConfig cfg = new SyncConfig.DorisSinkConfig();
        cfg.setTableIdentifier("fallback_db.orders");
        cfg.setMultiTable(true);
        SyncConfig.DorisSchemaSyncConfig sync = new SyncConfig.DorisSchemaSyncConfig();
        sync.setDatabase("explicit_db");
        cfg.setSchemaSync(sync);

        DorisRecord r = serialize(insertEvent("Orders", 1), cfg);
        assertEquals("explicit_db.Orders", r.getTableIdentifier());
    }

    @Test
    void multiTableTargetDatabaseFallsBackToTableIdentifierDatabase() {
        SyncConfig.DorisSinkConfig cfg = new SyncConfig.DorisSinkConfig();
        cfg.setTableIdentifier("fallback_db.orders");
        cfg.setMultiTable(true);

        DorisRecord r = serialize(insertEvent("Orders", 1), cfg);
        assertEquals("fallback_db.Orders", r.getTableIdentifier());
    }

    @Test
    void deleteEventCarriesDeleteSignAndRoutesTable() {
        Map<String, Object> before = new LinkedHashMap<>();
        before.put("Id", 7);
        ChangeEvent del = ChangeEvent.delete("dbo", "Orders", "00000001:00000000:0002", "tx1", before);

        DorisRecord r = serialize(del, multiTableCfg());
        assertEquals("ods.Orders", r.getTableIdentifier());
        String body = new String(r.getRow());
        assertTrue(body.contains("__DORIS_DELETE_SIGN__"), "delete sign missing: " + body);
    }

    @Test
    void enableDeleteFalseSetsDeleteSignToZero() {
        SyncConfig.DorisSinkConfig cfg = singleTableCfg();
        cfg.setEnableDelete(false);
        Map<String, Object> before = new LinkedHashMap<>();
        before.put("Id", 7);
        ChangeEvent del = ChangeEvent.delete("dbo", "Orders", "00000001:00000000:0002", "tx1", before);

        DorisRecord r = serialize(del, cfg);
        String body = new String(r.getRow());
        assertTrue(body.contains("\"__DORIS_DELETE_SIGN__\":\"0\""),
                "delete sign should be 0 when enableDelete=false: " + body);
    }

    @Test
    void changedOnlyUpdateUpsertCarriesPkColumnsAndNewValues() {
        // A Doris upsert without the key columns would write an unreferencable row.
        Map<String, ChangeEvent.ColumnChange> changed = new LinkedHashMap<>();
        changed.put("Status", new ChangeEvent.ColumnChange("NEW", "PAID"));
        ChangeEvent upd = ChangeEvent.updateColumns("dbo", "Orders",
                "00000001:00000000:0003", "tx1", changed, null);
        Map<String, Object> pk = new LinkedHashMap<>();
        pk.put("Id", 42);
        upd.setPrimaryKey(pk);

        String body = new String(serialize(upd, multiTableCfg()).getRow());
        assertTrue(body.contains("\"Id\":42"), "PK column missing from upsert row: " + body);
        assertTrue(body.contains("\"Status\":\"PAID\""), "changed value missing: " + body);
    }

    @Test
    void deleteWithoutBeforeImageStillCarriesPkForPkOnlyMode() {
        ChangeEvent del = ChangeEvent.delete("dbo", "Orders", "00000001:00000000:0004", "tx1", null);
        Map<String, Object> pk = new LinkedHashMap<>();
        pk.put("Id", 99);
        del.setPrimaryKey(pk);

        String body = new String(serialize(del, multiTableCfg()).getRow());
        assertTrue(body.contains("\"Id\":99"), "PK missing from pk-only DELETE row: " + body);
        assertTrue(body.contains("__DORIS_DELETE_SIGN__"), "delete sign missing: " + body);
    }
}
