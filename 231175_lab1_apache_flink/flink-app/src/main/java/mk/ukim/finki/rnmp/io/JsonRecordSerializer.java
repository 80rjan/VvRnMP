package mk.ukim.finki.rnmp.io;

import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.formats.json.JsonSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Writes an element as JSON with the symbol as Kafka key.
 *
 * <p>The default serializer of the Kafka sink stamps each record with the element's event time.
 * Our event times are weeks old, and Kafka's time-based retention (7 days by default) uses the
 * record timestamp, so the broker would delete the results within minutes. Leaving the timestamp
 * null makes Kafka use the current (wall-clock) time; the event time is in the JSON anyway.
 */
public class JsonRecordSerializer<T> implements KafkaRecordSerializationSchema<T> {

    private final String topic;
    private final SerializationSchema<T> keySerializer;
    private final JsonSerializationSchema<T> valueSerializer = new JsonSerializationSchema<>();

    public JsonRecordSerializer(String topic, SerializationSchema<T> keySerializer) {
        this.topic = topic;
        this.keySerializer = keySerializer;
    }

    @Override
    public void open(SerializationSchema.InitializationContext context, KafkaSinkContext sinkContext)
            throws Exception {
        keySerializer.open(context);
        valueSerializer.open(context);
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(T element, KafkaSinkContext context, Long timestamp) {
        return new ProducerRecord<>(topic, null, null,
                keySerializer.serialize(element), valueSerializer.serialize(element));
    }
}
