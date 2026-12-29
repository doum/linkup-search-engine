package newssearch.common;

import com.google.protobuf.MessageLite;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

public final class KafkaEventPublisher implements EventPublisher, AutoCloseable {

    private final KafkaProducer<String, byte[]> producer;

    public KafkaEventPublisher(String bootstrapServers) {
        producer = new KafkaProducer<>(Map.of(
                "bootstrap.servers", bootstrapServers,
                "acks", "all",
                "enable.idempotence", true,
                "max.block.ms", 10_000,
                "request.timeout.ms", 10_000,
                "delivery.timeout.ms", 30_000),
                new StringSerializer(), new ByteArraySerializer());
    }

    @Override
    public <T extends MessageLite> CompletableFuture<Void> publish(Topic<T> topic, String key, T message) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        try {
            producer.send(new ProducerRecord<>(topic.name(), key, message.toByteArray()), (metadata, error) -> {
                if (error == null) {
                    result.complete(null);
                } else {
                    result.completeExceptionally(error);
                }
            });
        } catch (KafkaException e) {
            result.completeExceptionally(e);
        }
        return result;
    }

    @Override
    public void close() {
        producer.close(Duration.ofSeconds(5));
    }
}
