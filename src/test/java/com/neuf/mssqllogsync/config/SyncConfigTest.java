package com.neuf.mssqllogsync.config;

import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.Constructor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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

    // ---- strict unknown-key rejection (ConfigLoader.StrictBeanConstructor) ----

    /** Parse through the same constructor ConfigLoader uses in production. */
    private static SyncConfig parseStrict(String yaml) {
        Yaml y = new Yaml(new ConfigLoader.StrictBeanConstructor(SyncConfig.class, new LoaderOptions()));
        return y.loadAs(yaml, SyncConfig.class);
    }

    private static String chainMessage(Throwable e) {
        StringBuilder sb = new StringBuilder();
        for (Throwable t = e; t != null; t = t.getCause()) sb.append(t.getMessage()).append('\n');
        return sb.toString();
    }

    @Test
    void strictParse_validNestedKeys_allAccepted() {
        SyncConfig cfg = parseStrict("source:\n"
                + "  jdbcUrl: x\n"
                + "  transactionBuffer:\n"
                + "    maxActiveTransactions: 50\n"
                + "  output:\n"
                + "    update:\n"
                + "      mode: full-image\n"
                + "sink:\n"
                + "  type: console\n");
        assertEquals(50, cfg.getSource().getTransactionBuffer().getMaxActiveTransactions());
        assertEquals("full-image", cfg.getSource().getOutput().getUpdate().getMode());
    }

    @Test
    void strictParse_unknownNestedKey_failsFastNamingClassAndLine() {
        // The dangerous case: plain Constructor silently DROPS this key and runs on defaults.
        Throwable thrown = assertThrows(Throwable.class, () ->
                parseStrict("sink:\n  doris:\n    schemaSync:\n      unknowndeep: true\n"));
        String msg = chainMessage(thrown);
        assertTrue(msg.contains("Unknown configuration property 'unknowndeep'"), msg);
        assertTrue(msg.contains("DorisSchemaSyncConfig"), msg);
        assertTrue(msg.contains("at line 4"), msg);
    }

    @Test
    void strictParse_unknownRootKey_rejected() {
        Throwable thrown = assertThrows(Throwable.class, () -> parseStrict("bogusRoot: 1\n"));
        assertTrue(chainMessage(thrown).contains("bogusRoot"), chainMessage(thrown));
    }

    @Test
    void strictParse_typoOfRealOption_rejected() {
        // "batchSize" misspelled as "batchsize" must not run with the default batch size.
        Throwable thrown = assertThrows(Throwable.class, () ->
                parseStrict("source:\n  jdbcUrl: x\n  batchsize: 999\n"));
        assertTrue(chainMessage(thrown).contains("batchsize"), chainMessage(thrown));
    }

    @Test
    void strictParse_listOfStrings_stillWorks() {
        SyncConfig cfg = parseStrict("source:\n  jdbcUrl: x\n  tables:\n    - dbo.A\n    - dbo.B\n");
        assertEquals(2, cfg.getSource().getTables().size());
        assertEquals("dbo.A", cfg.getSource().getTables().get(0));
    }
}
