package com.neuf.mssqllogsync.sink.kafka;

import com.neuf.mssqllogsync.config.SyncConfig;
import com.neuf.mssqllogsync.event.ChangeEvent;
import com.neuf.mssqllogsync.sink.serializer.ChangeEventSerializer;
import com.neuf.mssqllogsync.sink.serializer.DebeziumJsonSerializer;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Properties;

/**
 * Build a Flink 1.18 {@link KafkaSink} for {@link ChangeEvent} from job configuration.
 *
 * <p>Bridges three pluggable parts:
 * <ol>
 *   <li>{@link TopicRouter} — chooses the destination topic per event</li>
 *   <li>{@link ChangeEventSerializer} — encodes the wire payload (today: debezium-json)</li>
 *   <li>{@link DeliveryGuarantee} — at-least-once or exactly-once (Kafka transactions)</li>
 * </ol>
 *
 * <p>Use {@code DataStream.sinkTo(builder.build(...))} from the job graph.
 */
public final class KafkaSinkBuilder {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaSinkBuilder.class);

    private KafkaSinkBuilder() {}

    public static KafkaSink<ChangeEvent> build(SyncConfig.KafkaSinkConfig cfg) {
        if (cfg == null) {
            throw new IllegalArgumentException("sink.kafka config is required");
        }
        if (cfg.getBootstrapServers() == null || cfg.getBootstrapServers().isEmpty()) {
            throw new IllegalArgumentException("sink.kafka.bootstrapServers is required");
        }

        ChangeEventSerializer serializer = resolveSerializer(cfg);
        TopicRouter router = TopicRouter.fromConfig(cfg.getRouting());
        String keyStrategy = cfg.getKey() == null || cfg.getKey().getStrategy() == null
                ? "pk" : cfg.getKey().getStrategy().toLowerCase();

        KafkaRecordSerializationSchema<ChangeEvent> recordSchema =
                new ChangeEventRecordSerializationSchema(serializer, router, keyStrategy);

        DeliveryGuarantee guarantee = parseDelivery(cfg.getDelivery());

        Properties producerProps = buildProducerProps(cfg);

        org.apache.flink.connector.kafka.sink.KafkaSinkBuilder<ChangeEvent> builder =
                KafkaSink.<ChangeEvent>builder()
                        .setBootstrapServers(cfg.getBootstrapServers())
                        .setKafkaProducerConfig(producerProps)
                        .setRecordSerializer(recordSchema)
                        .setDeliveryGuarantee(guarantee);

        if (guarantee == DeliveryGuarantee.EXACTLY_ONCE) {
            String prefix = cfg.getDelivery() != null
                    ? cfg.getDelivery().getTransactionalIdPrefix() : "mssql-log-sync";
            if (prefix == null || prefix.isEmpty()) {
                throw new IllegalArgumentException(
                        "sink.kafka.delivery.transactionalIdPrefix is required for exactly-once");
            }
            builder.setTransactionalIdPrefix(prefix);
        }

        LOG.info("KafkaSink built: bootstrap={} format={} routing.mode={} delivery={} keyStrategy={}",
                cfg.getBootstrapServers(),
                serializer.format(),
                cfg.getRouting() != null ? cfg.getRouting().getMode() : "per-table",
                guarantee, keyStrategy);

        return builder.build();
    }

    private static ChangeEventSerializer resolveSerializer(SyncConfig.KafkaSinkConfig cfg) {
        String format = cfg.getFormat() == null ? "debezium-json" : cfg.getFormat().toLowerCase();
        switch (format) {
            case DebeziumJsonSerializer.FORMAT:
                return new DebeziumJsonSerializer(
                        cfg.getConnectorName(), cfg.getConnectorVersion(), cfg.getDatabaseName());
            default:
                throw new IllegalArgumentException(
                        "Unsupported sink.kafka.format: " + format + " (today: debezium-json)");
        }
    }

    private static DeliveryGuarantee parseDelivery(SyncConfig.KafkaDeliveryConfig cfg) {
        String s = cfg == null || cfg.getSemantic() == null
                ? "at-least-once" : cfg.getSemantic().toLowerCase();
        switch (s) {
            case "exactly-once":
                return DeliveryGuarantee.EXACTLY_ONCE;
            case "none":
                return DeliveryGuarantee.NONE;
            case "at-least-once":
            default:
                return DeliveryGuarantee.AT_LEAST_ONCE;
        }
    }

    private static Properties buildProducerProps(SyncConfig.KafkaSinkConfig cfg) {
        Properties p = new Properties();
        // Sensible defaults: idempotent producer, snappy compression, modest batching.
        p.setProperty(ProducerConfig.ACKS_CONFIG, "all");
        p.setProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.setProperty(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        p.setProperty(ProducerConfig.LINGER_MS_CONFIG, "20");
        p.setProperty(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5");

        // Allow the long Kafka transaction window required by Flink 2PC.
        if (cfg.getDelivery() != null
                && "exactly-once".equalsIgnoreCase(cfg.getDelivery().getSemantic())) {
            long timeoutMs = cfg.getDelivery().getTransactionTimeoutMs();
            if (timeoutMs > 0) {
                p.setProperty(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG,
                        String.valueOf(timeoutMs));
            }
        }

        // User-supplied properties override defaults.
        if (cfg.getProducerProps() != null) {
            for (Map.Entry<String, String> e : cfg.getProducerProps().entrySet()) {
                if (e.getKey() != null && e.getValue() != null) {
                    p.setProperty(e.getKey(), e.getValue());
                }
            }
        }
        return p;
    }

    /**
     * Adapts our {@link ChangeEventSerializer} + {@link TopicRouter} pair into the
     * Flink Kafka connector's {@link KafkaRecordSerializationSchema} interface.
     */
    static final class ChangeEventRecordSerializationSchema
            implements KafkaRecordSerializationSchema<ChangeEvent> {

        private static final long serialVersionUID = 1L;

        private final ChangeEventSerializer serializer;
        private final TopicRouter router;
        private final String keyStrategy;

        private transient Counter serializedRows;
        private transient Counter serializeErrors;

        ChangeEventRecordSerializationSchema(ChangeEventSerializer serializer,
                                             TopicRouter router,
                                             String keyStrategy) {
            this.serializer = serializer;
            this.router = router;
            this.keyStrategy = keyStrategy == null ? "pk" : keyStrategy;
        }

        @Override
        public void open(SerializationSchema.InitializationContext context,
                         KafkaSinkContext sinkContext) {
            MetricGroup g = context.getMetricGroup()
                    .addGroup("mssql").addGroup("sink").addGroup("kafka");
            this.serializedRows = g.counter("serializedRows");
            this.serializeErrors = g.counter("serializeErrors");
        }

        @Override
        public ProducerRecord<byte[], byte[]> serialize(ChangeEvent event,
                                                        KafkaSinkContext context,
                                                        Long timestamp) {
            try {
                String topic = router.topic(event);
                if (topic == null || topic.isEmpty()) {
                    if (serializeErrors != null) {
                        serializeErrors.inc();
                    }
                    throw new RuntimeException(
                            "Topic routing returned null/empty for event (lsn=" + event.getLsn() + ")");
                }
                byte[] key = serializeKey(event);
                byte[] value = serializer.serializeValue(event);
                if (serializedRows != null) {
                    serializedRows.inc();
                }
                return new ProducerRecord<>(topic, null, event.getTs() > 0 ? event.getTs() : null,
                        key, value);
            } catch (Exception ex) {
                if (serializeErrors != null) {
                    serializeErrors.inc();
                }
                throw new RuntimeException(
                        "Failed to serialize ChangeEvent for Kafka (lsn=" + event.getLsn() + ")", ex);
            }
        }

        private byte[] serializeKey(ChangeEvent event) throws Exception {
            switch (keyStrategy) {
                case "none":
                    return null;
                case "table":
                    return (event.getSchema() + "." + event.getTable()).getBytes(StandardCharsets.UTF_8);
                case "pk":
                default:
                    return serializer.serializeKey(event);
            }
        }
    }
}
