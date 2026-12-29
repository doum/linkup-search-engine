package newssearch.common;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.MessageLite;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Feeds a topic to a {@link MessageProcessor} on its own thread. A message whose processing fails is
 * tried again until it succeeds, so nothing is skipped while, say, storage is down.
 *
 * <p>Records {@code kafka_messages_seconds} by group, topic, message type and result, and
 * {@code kafka_assigned_partitions}.
 */
public final class KafkaSubscriber<T extends MessageLite> implements BooleanSupplier, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaSubscriber.class);
    private static final Duration POLL = Duration.ofMillis(500);
    private static final Duration RETRY_DELAY = Duration.ofSeconds(2);

    private final Topic<T> topic;
    private final MessageProcessor<T> processor;
    private final Consumer<String, byte[]> consumer;
    private final MeterRegistry metrics;
    private final Map<Integer, Long> nextOffsets = new HashMap<>();
    private final Map<Integer, Long> committed = new HashMap<>();
    private final Thread thread;
    private volatile boolean closed;
    private volatile int assigned;

    public KafkaSubscriber(String bootstrapServers, Topic<T> topic, MessageProcessor<T> processor, MeterRegistry metrics) {
        this(new KafkaConsumer<>(Map.of(
                "bootstrap.servers", bootstrapServers,
                "group.id", topic.group(),
                "enable.auto.commit", false,
                "auto.offset.reset", "earliest"),
                new StringDeserializer(), new ByteArrayDeserializer()), topic, processor, metrics);
    }

    KafkaSubscriber(Consumer<String, byte[]> consumer, Topic<T> topic, MessageProcessor<T> processor, MeterRegistry metrics) {
        this.consumer = consumer;
        this.topic = topic;
        this.processor = processor;
        this.metrics = metrics;
        Gauge.builder("kafka.assigned.partitions", () -> assigned).tag("group", topic.group()).tag("topic", topic.name())
                .register(metrics);
        timer("unknown", "unreadable"); // visible as 0 before the first one
        this.thread = Thread.ofPlatform().name("subscriber-" + topic.name()).start(this::run);
    }

    /** Whether it is still consuming. */
    @Override
    public boolean getAsBoolean() {
        return thread.isAlive();
    }

    @Override
    public void close() {
        closed = true;
        consumer.wakeup();
        try {
            thread.join(Duration.ofSeconds(10));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void run() {
        try (consumer) {
            consumer.subscribe(List.of(topic.name()), new Rebalance());
            while (!closed) {
                try {
                    if (!pollOnce()) {
                        Thread.sleep(RETRY_DELAY);
                    }
                } catch (WakeupException e) {
                    // Closing.
                } catch (KafkaException e) {
                    LOG.error("Reading {} failed, trying again", topic.name(), e);
                    Thread.sleep(RETRY_DELAY);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException | Error e) {
            LOG.error("Stopped consuming {}", topic.name(), e);
            throw e;
        }
    }

    /** False if something failed and should be tried again after a pause. */
    private boolean pollOnce() throws InterruptedException {
        // Polling continues while busy: otherwise Kafka would give the partitions to another process.
        if (processor.ready()) {
            consumer.resume(consumer.paused());
        } else {
            consumer.pause(consumer.assignment());
        }
        ConsumerRecords<String, byte[]> records = consumer.poll(POLL);
        boolean succeeded = true;
        for (TopicPartition partition : records.partitions()) {
            for (ConsumerRecord<String, byte[]> message : records.records(partition)) {
                if (!processor.ready()) {
                    consumer.seek(partition, message.offset());
                    break;
                }
                if (!process(message)) {
                    consumer.seek(partition, message.offset());
                    succeeded = false;
                    break;
                }
                nextOffsets.put(partition.partition(), message.offset() + 1);
            }
        }
        return checkpoint() && succeeded;
    }

    private boolean process(ConsumerRecord<String, byte[]> message) throws InterruptedException {
        Timer.Sample timer = Timer.start(metrics);
        T content;
        try {
            content = topic.parser().parseFrom(message.value());
        } catch (InvalidProtocolBufferException e) {
            // Not sent to the dead-letter topic yet.
            LOG.error("Skipped unreadable message {}-{}@{}", topic.name(), message.partition(), message.offset(), e);
            record(timer, "unknown", "unreadable");
            return true;
        }
        String type = topic.typeOf().apply(content);
        try {
            processor.handle(content, new MessageHandler.Position(message.partition(), message.offset()));
            record(timer, type, "processed");
            return true;
        } catch (InterruptedException e) {
            throw e;
        } catch (Exception e) {
            LOG.error("Processing {}-{}@{} failed, trying again", topic.name(), message.partition(), message.offset(), e);
            record(timer, type, "failed");
            return false;
        }
    }

    private void record(Timer.Sample timer, String type, String result) {
        timer.stop(timer(type, result));
        timer(type, "failed"); // visible as 0 before the first one
    }

    private Timer timer(String type, String result) {
        return Timer.builder("kafka.messages").tag("group", topic.group()).tag("topic", topic.name())
                .tag("type", type).tag("result", result).register(metrics);
    }

    private boolean checkpoint() throws InterruptedException {
        Map<Integer, Long> safe;
        try {
            safe = processor.checkpoint(Map.copyOf(nextOffsets));
        } catch (InterruptedException e) {
            throw e;
        } catch (Exception e) {
            LOG.error("Saving progress on {} failed, trying again", topic.name(), e);
            return false;
        }
        Map<TopicPartition, OffsetAndMetadata> changed = new HashMap<>();
        for (TopicPartition partition : consumer.assignment()) {
            Long offset = safe.get(partition.partition());
            if (offset != null && !offset.equals(committed.get(partition.partition()))) {
                changed.put(partition, new OffsetAndMetadata(offset));
            }
        }
        if (!changed.isEmpty()) {
            consumer.commitSync(changed);
            changed.forEach((partition, offset) -> committed.put(partition.partition(), offset.offset()));
        }
        return true;
    }

    private final class Rebalance implements ConsumerRebalanceListener {

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            for (TopicPartition partition : partitions) {
                nextOffsets.remove(partition.partition());
                committed.remove(partition.partition());
            }
            assigned = consumer.assignment().size() - partitions.size();
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            assigned = consumer.assignment().size();
            Optional<Map<Integer, Long>> saved;
            try {
                saved = processor.startOffsets();
            } catch (Exception e) {
                throw new KafkaException("Could not read the saved offsets", e);
            }
            saved.ifPresent(offsets -> partitions.forEach(
                    partition -> consumer.seek(partition, offsets.getOrDefault(partition.partition(), 0L))));
        }
    }
}
