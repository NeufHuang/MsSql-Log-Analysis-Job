package com.neuf.mssqllogsync.sink.kafka;

import com.neuf.mssqllogsync.config.SyncConfig;
import com.neuf.mssqllogsync.event.ChangeEvent;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;

import static org.junit.jupiter.api.Assertions.*;

class TopicRouterTest {

    private static ChangeEvent insertEvent(String schema, String table) {
        return ChangeEvent.insert(schema, table, "lsn", "tx", new LinkedHashMap<>());
    }

    @Test
    void perTable_default_buildsPrefixSchemaTable() {
        SyncConfig.KafkaRoutingConfig cfg = new SyncConfig.KafkaRoutingConfig();
        cfg.setMode("per-table");
        cfg.setTopicPrefix("mssql");

        TopicRouter r = TopicRouter.fromConfig(cfg);
        assertEquals("mssql.dbo.SyncOrders", r.topic(insertEvent("dbo", "SyncOrders")));
        assertEquals("mssql.dbo.SyncCustomers", r.topic(insertEvent("dbo", "SyncCustomers")));
    }

    @Test
    void perTable_withCustomPrefix() {
        SyncConfig.KafkaRoutingConfig cfg = new SyncConfig.KafkaRoutingConfig();
        cfg.setMode("per-table");
        cfg.setTopicPrefix("cdc.prod");
        TopicRouter r = TopicRouter.fromConfig(cfg);
        assertEquals("cdc.prod.dbo.X", r.topic(insertEvent("dbo", "X")));
    }

    @Test
    void single_routesAllEventsToFixedTopic() {
        SyncConfig.KafkaRoutingConfig cfg = new SyncConfig.KafkaRoutingConfig();
        cfg.setMode("single");
        cfg.setTopic("cdc.all");

        TopicRouter r = TopicRouter.fromConfig(cfg);
        assertEquals("cdc.all", r.topic(insertEvent("dbo", "A")));
        assertEquals("cdc.all", r.topic(insertEvent("sales", "B")));
    }

    @Test
    void single_missingTopic_throws() {
        SyncConfig.KafkaRoutingConfig cfg = new SyncConfig.KafkaRoutingConfig();
        cfg.setMode("single");
        cfg.setTopic(null);
        assertThrows(IllegalArgumentException.class, () -> TopicRouter.fromConfig(cfg));
    }

    @Test
    void nullConfig_fallsBackToPerTableDefaultPrefix() {
        TopicRouter r = TopicRouter.fromConfig(null);
        assertEquals("mssql.dbo.X", r.topic(insertEvent("dbo", "X")));
    }

    @Test
    void unknownMode_fallsBackToPerTable() {
        SyncConfig.KafkaRoutingConfig cfg = new SyncConfig.KafkaRoutingConfig();
        cfg.setMode("bogus");
        cfg.setTopicPrefix("mssql");
        TopicRouter r = TopicRouter.fromConfig(cfg);
        assertEquals("mssql.dbo.X", r.topic(insertEvent("dbo", "X")));
    }
}
