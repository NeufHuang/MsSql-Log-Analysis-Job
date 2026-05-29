package com.neuf.mssqllogsync.sink.kafka;

import com.neuf.mssqllogsync.config.SyncConfig;
import com.neuf.mssqllogsync.event.ChangeEvent;

import java.io.Serializable;

/**
 * Maps a {@link ChangeEvent} to its destination Kafka topic.
 *
 * <p>Two built-in strategies driven by {@code sink.kafka.routing.mode}:
 * <ul>
 *   <li>{@code single}     — every event goes to {@code routing.topic}</li>
 *   <li>{@code per-table}  — topic = {@code routing.topicPrefix + "." + schema + "." + table}</li>
 * </ul>
 */
@FunctionalInterface
public interface TopicRouter extends Serializable {

    String topic(ChangeEvent event);

    /** Build a router from configuration. */
    static TopicRouter fromConfig(SyncConfig.KafkaRoutingConfig cfg) {
        if (cfg == null) {
            return new PerTableTopicRouter("mssql");
        }
        String mode = cfg.getMode() == null ? "per-table" : cfg.getMode().toLowerCase();
        switch (mode) {
            case "single":
                String t = cfg.getTopic();
                if (t == null || t.isEmpty()) {
                    throw new IllegalArgumentException("sink.kafka.routing.topic is required when routing.mode=single");
                }
                return new SingleTopicRouter(t);
            case "per-table":
            default:
                String prefix = cfg.getTopicPrefix() == null ? "mssql" : cfg.getTopicPrefix();
                return new PerTableTopicRouter(prefix);
        }
    }

    /** All events land on a single hard-coded topic. */
    final class SingleTopicRouter implements TopicRouter {
        private static final long serialVersionUID = 1L;
        private final String topic;
        public SingleTopicRouter(String topic) { this.topic = topic; }
        @Override public String topic(ChangeEvent event) { return topic; }
    }

    /** Per-table fan-out: {@code prefix.schema.table}. */
    final class PerTableTopicRouter implements TopicRouter {
        private static final long serialVersionUID = 1L;
        private final String prefix;
        public PerTableTopicRouter(String prefix) { this.prefix = prefix; }
        @Override
        public String topic(ChangeEvent event) {
            return prefix + "." + event.getSchema() + "." + event.getTable();
        }
    }
}
