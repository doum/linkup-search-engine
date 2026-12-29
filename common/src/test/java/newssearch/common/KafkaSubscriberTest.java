package newssearch.common;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import newssearch.proto.v1.IndexingOrder;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/** The real polling loop, with Kafka's own fake consumer. */
class KafkaSubscriberTest {

    private static final String TOPIC = Topic.INDEXING_ORDERS.name();
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);

    private final MockConsumer<String, byte[]> consumer = new MockConsumer<>("earliest");
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final List<String> handled = new CopyOnWriteArrayList<>();

    private class Recorder implements MessageProcessor<IndexingOrder> {
        @Override
        public void handle(IndexingOrder order, Position position) throws Exception {
            handled.add(order.getDocId());
        }
    }

    private KafkaSubscriber<IndexingOrder> start(MessageProcessor<IndexingOrder> processor, byte[]... messages) {
        consumer.schedulePollTask(() -> {
            consumer.updateBeginningOffsets(Map.of(PARTITION, 0L));
            consumer.rebalance(List.of(PARTITION));
            for (int i = 0; i < messages.length; i++) {
                consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, i, "key", messages[i]));
            }
        });
        return new KafkaSubscriber<>(consumer, Topic.INDEXING_ORDERS, processor, metrics);
    }

    private long messages(String type, String result) {
        var timer = metrics.find("kafka.messages").tags("group", "indexer", "topic", TOPIC, "type", type, "result", result).timer();
        return timer == null ? 0 : timer.count();
    }

    private static byte[] message(String id) {
        return IndexingOrder.newBuilder().setDocId(id).build().toByteArray();
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        for (int i = 0; i < 1000 && !condition.getAsBoolean(); i++) {
            Thread.sleep(10);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }

    private long committed() {
        var offset = consumer.committed(Set.of(PARTITION)).get(PARTITION);
        return offset == null ? -1 : offset.offset();
    }

    @Test
    void skipsUnreadableMessagesAndCommits() throws Exception {
        try (KafkaSubscriber<IndexingOrder> subscriber = start(new Recorder(), message("a"), new byte[] {1, 2, 3}, message("b"))) {
            await(() -> committed() == 3);
            assertThat(handled).containsExactly("a", "b");
            assertThat(messages("index", "processed")).isEqualTo(2);
            assertThat(messages("unknown", "unreadable")).isEqualTo(1);
            assertThat(metrics.get("kafka.assigned.partitions").gauge().value()).isEqualTo(1);
            assertThat(subscriber.getAsBoolean()).isTrue();
        }
    }

    @Test
    void retriesWithoutSkippingOrReordering() throws Exception {
        MessageProcessor<IndexingOrder> failsOnce = new Recorder() {
            private boolean failed;

            @Override
            public void handle(IndexingOrder order, Position position) throws Exception {
                if (order.getDocId().equals("b") && !failed) {
                    failed = true;
                    throw new IllegalStateException("storage is down");
                }
                super.handle(order, position);
            }
        };
        try (KafkaSubscriber<IndexingOrder> _ = start(failsOnce, message("a"), message("b"), message("c"))) {
            // The fake forgets messages once they were polled, unlike Kafka.
            await(() -> committed() == 1); // by then it also went back to the failed message
            consumer.schedulePollTask(() -> {
                consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, 1, "key", message("b")));
                consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, 2, "key", message("c")));
            });
            await(() -> committed() == 3);
            assertThat(handled).containsExactly("a", "b", "c");
            assertThat(messages("index", "failed")).isEqualTo(1);
        }
    }

    @Test
    void startsAtTheProcessorsOwnOffsets() throws Exception {
        MessageProcessor<IndexingOrder> processor = new Recorder() {
            @Override
            public Optional<Map<Integer, Long>> startOffsets() {
                return Optional.of(Map.of(0, 1L));
            }

            @Override
            public Map<Integer, Long> checkpoint(Map<Integer, Long> nextOffsets) {
                return Map.of(); // nothing is safe yet
            }
        };
        try (KafkaSubscriber<IndexingOrder> _ = start(processor, message("a"), message("b"))) {
            await(() -> !handled.isEmpty());
            Thread.sleep(100);
            assertThat(handled).containsExactly("b");
            assertThat(committed()).isEqualTo(-1);
        }
    }

    /** After a crash between saving and committing, Kafka is behind what the processor has saved. */
    @Test
    void bringsKafkaUpToDateWithoutNewMessages() throws Exception {
        MessageProcessor<IndexingOrder> processor = new Recorder() {
            @Override
            public Optional<Map<Integer, Long>> startOffsets() {
                return Optional.of(Map.of(0, 2L));
            }

            @Override
            public Map<Integer, Long> checkpoint(Map<Integer, Long> nextOffsets) {
                return Map.of(0, 2L, 1, 9L); // partition 1 belongs to another consumer
            }
        };
        try (KafkaSubscriber<IndexingOrder> _ = start(processor)) {
            await(() -> committed() == 2);
            assertThat(handled).isEmpty();
            assertThat(consumer.committed(Set.of(new TopicPartition(TOPIC, 1))).get(new TopicPartition(TOPIC, 1))).isNull();
        }
    }

    @Test
    void pausesWhileTheProcessorIsFull() throws Exception {
        MessageProcessor<IndexingOrder> takesOne = new Recorder() {
            @Override
            public boolean ready() {
                return handled.isEmpty();
            }
        };
        try (KafkaSubscriber<IndexingOrder> _ = start(takesOne, message("a"), message("b"))) {
            await(() -> consumer.paused().contains(PARTITION));
            assertThat(handled).containsExactly("a");
            assertThat(committed()).isEqualTo(1);
        }
    }

    @Test
    void stopsPromptly() {
        KafkaSubscriber<IndexingOrder> subscriber = start(new Recorder());
        long start = System.nanoTime();
        subscriber.close();
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
        assertThat(subscriber.getAsBoolean()).isFalse();
    }
}
