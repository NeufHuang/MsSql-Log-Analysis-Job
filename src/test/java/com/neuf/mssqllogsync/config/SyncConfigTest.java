package com.neuf.mssqllogsync.config;

import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.Constructor;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SyncConfigTest {

    private static SyncConfig parse(String yaml) {
        Yaml y = new Yaml(new Constructor(SyncConfig.class, new LoaderOptions()));
        return y.loadAs(yaml, SyncConfig.class);
    }

    @Test
    void singleInstanceDefaultsToTrue() {
        SyncConfig cfg = parse("source:\n  jdbcUrl: jdbc:sqlserver://h:1433;databaseName=d\n");
        org.junit.jupiter.api.Assertions.assertTrue(cfg.getSource().isSingleInstance());
    }

    @Test
    void singleInstanceOverrideFromYaml() {
        SyncConfig cfg = parse("source:\n"
                + "  jdbcUrl: jdbc:sqlserver://h:1433;databaseName=d\n"
                + "  singleInstance: false\n");
        org.junit.jupiter.api.Assertions.assertFalse(cfg.getSource().isSingleInstance());
    }

    @Test
    void autoEnrichVarColumnsDefaultsTrue() {
        SyncConfig cfg = parse("source:\n  jdbcUrl: jdbc:sqlserver://h:1433;databaseName=d\n");
        org.junit.jupiter.api.Assertions.assertTrue(
                cfg.getSource().getOutput().getUpdate().isAutoEnrichVarColumns());
    }

    @Test
    void autoEnrichVarColumnsOverrideFromYaml() {
        SyncConfig cfg = parse("source:\n"
                + "  jdbcUrl: jdbc:sqlserver://h:1433;databaseName=d\n"
                + "  output:\n"
                + "    update:\n"
                + "      autoEnrichVarColumns: false\n");
        org.junit.jupiter.api.Assertions.assertFalse(
                cfg.getSource().getOutput().getUpdate().isAutoEnrichVarColumns());
    }

    @Test
    void transactionBufferDefaultsAreSane() {
        SyncConfig cfg = parse("source:\n  jdbcUrl: jdbc:sqlserver://h:1433;databaseName=d\n");
        SyncConfig.TransactionBufferConfig tb = cfg.getSource().getTransactionBuffer();
        assertEquals(1000, tb.getMaxActiveTransactions());
        assertEquals(10000, tb.getMaxEventsPerTransaction());
    }

    @Test
    void transactionBufferOverridesFromYaml() {
        SyncConfig cfg = parse("source:\n"
                + "  jdbcUrl: jdbc:sqlserver://h:1433;databaseName=d\n"
                + "  transactionBuffer:\n"
                + "    maxActiveTransactions: 50\n"
                + "    maxEventsPerTransaction: 5000\n");
        SyncConfig.TransactionBufferConfig tb = cfg.getSource().getTransactionBuffer();
        assertEquals(50, tb.getMaxActiveTransactions());
        assertEquals(5000, tb.getMaxEventsPerTransaction());
    }

    @Test
    void transactionTrackerHonorsConfiguredLimits() {
        SyncConfig cfg = parse("source:\n"
                + "  jdbcUrl: jdbc:sqlserver://h:1433;databaseName=d\n"
                + "  transactionBuffer:\n"
                + "    maxActiveTransactions: 100\n"
                + "    maxEventsPerTransaction: 100\n");
        SyncConfig.TransactionBufferConfig tb = cfg.getSource().getTransactionBuffer();
        com.neuf.mssqllogsync.source.TransactionTracker tracker =
                new com.neuf.mssqllogsync.source.TransactionTracker(
                        tb.getMaxActiveTransactions(), tb.getMaxEventsPerTransaction());
        // 100 events fits, 101st fails fast.
        tracker.begin("tx1", "lsn0", "user_transaction");
        for (int i = 0; i < 100; i++) {
            tracker.buffer("tx1", "lsn" + i, insert(i));
        }
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                () -> tracker.buffer("tx1", "lsn101", insert(101)));
    }

    private static com.neuf.mssqllogsync.event.ChangeEvent insert(int id) {
        java.util.Map<String, Object> row = new java.util.LinkedHashMap<>();
        row.put("Id", id);
        return com.neuf.mssqllogsync.event.ChangeEvent.insert("dbo", "T", "lsn", "tx1", row);
    }
}
