package mk.ukim.finki.rnmp.io;

import mk.ukim.finki.rnmp.model.Trade;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.json.JsonDeserializationSchema;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Kafka source, sinks and topic setup. All messages are JSON. */
public final class KafkaIO {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaIO.class);

    private KafkaIO() {
    }

    /**
     * @param offset  "earliest" or "latest": where to start reading the topic
     * @param bounded stop at the offsets that are the latest when the job starts (end of input)
     */
    public static KafkaSource<Trade> tradeSource(String bootstrap, String topic, String groupId,
                                                 String offset, boolean bounded) {
        OffsetsInitializer start = switch (offset) {
            case "earliest" -> OffsetsInitializer.earliest();
            case "latest" -> OffsetsInitializer.latest();
            default -> throw new IllegalArgumentException("--offset must be earliest or latest, got " + offset);
        };
        var builder = KafkaSource.<Trade>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(topic)
                .setGroupId(groupId)
                .setStartingOffsets(start)
                .setValueOnlyDeserializer(new JsonDeserializationSchema<>(Trade.class, KafkaIO::lenientMapper))
                .setProperty("partition.discovery.interval.ms", "10000");
        if (bounded) {
            builder.setBounded(OffsetsInitializer.latest());
        }
        return builder.build();
    }

    /** JSON sink; the Kafka key is the symbol so a symbol's results stay in one partition. */
    public static <T> KafkaSink<T> jsonSink(String bootstrap, String topic, SerializationSchema<T> keySerializer) {
        return KafkaSink.<T>builder()
                .setBootstrapServers(bootstrap)
                .setRecordSerializer(new JsonRecordSerializer<>(topic, keySerializer))
                // No checkpointing in this app, so no transactions: records are sent as they come.
                .setDeliveryGuarantee(DeliveryGuarantee.NONE)
                .build();
    }

    public static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Creates missing topics. The input topic must exist before the source starts, otherwise in
     * "latest" mode the source would only find it at the next partition discovery.
     */
    public static void ensureTopics(String bootstrap, Map<String, Integer> topicPartitions) {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
            Set<String> existing = admin.listTopics().names().get();
            List<NewTopic> missing = new ArrayList<>();
            topicPartitions.forEach((name, partitions) -> {
                if (!existing.contains(name)) {
                    missing.add(new NewTopic(name, partitions, (short) 1));
                }
            });
            if (!missing.isEmpty()) {
                admin.createTopics(missing).all().get();
                LOG.info("Created topics {}", missing);
            }
        } catch (Exception e) {
            throw new IllegalStateException("Cannot reach Kafka at " + bootstrap + " to create topics", e);
        }
    }

    private static ObjectMapper lenientMapper() {
        return new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    }
}
