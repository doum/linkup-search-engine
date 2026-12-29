package newssearch.common;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MultiGauge;
import io.micrometer.core.instrument.Tags;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Measures how far each consumer group is, from outside: a consumer that is down can't report its own lag.
 * One service runs this for all groups.
 */
public final class KafkaOffsets implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaOffsets.class);
    private static final int INTERVAL_SECONDS = 5;

    /** @param start the oldest message that still exists
     *  @param end the next message to be written
     *  @param committed the next message to be read, or null if the group has committed nothing */
    record Partition(String topic, String group, int number, long start, long end, Long committed) {

        /** How many messages the group still has to read. */
        long lag() {
            return end - Math.clamp(committed == null ? start : committed, start, end);
        }
    }

    @FunctionalInterface
    interface Source {
        List<Partition> read() throws Exception;
    }

    private final Source source;
    private final MultiGauge start;
    private final MultiGauge end;
    private final MultiGauge committed;
    private final MultiGauge lag;
    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon().name("kafka-offsets").factory());
    private final AutoCloseable connection;

    public static KafkaOffsets watch(String bootstrapServers, MeterRegistry metrics) {
        Admin admin = Admin.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 2000,
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 3000));
        KafkaOffsets offsets = new KafkaOffsets(() -> read(admin), metrics, () -> admin.close(Duration.ofSeconds(1)));
        offsets.scheduler.scheduleWithFixedDelay(offsets::update, 0, INTERVAL_SECONDS, TimeUnit.SECONDS);
        return offsets;
    }

    KafkaOffsets(Source source, MeterRegistry metrics, AutoCloseable connection) {
        this.source = source;
        this.connection = connection;
        this.start = MultiGauge.builder("kafka.partition.start.offset").register(metrics);
        this.end = MultiGauge.builder("kafka.partition.end.offset").register(metrics);
        this.committed = MultiGauge.builder("kafka.group.committed.offset").register(metrics);
        this.lag = MultiGauge.builder("kafka.group.lag").register(metrics);
    }

    void update() {
        List<Partition> partitions;
        try {
            partitions = source.read();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        } catch (Exception e) {
            // Unknown is shown as a gap: old numbers would look like a healthy, idle Kafka.
            LOG.warn("Could not read the offsets: {}", e.toString());
            partitions = List.of();
        }
        List<MultiGauge.Row<?>> starts = new ArrayList<>();
        List<MultiGauge.Row<?>> ends = new ArrayList<>();
        List<MultiGauge.Row<?>> commits = new ArrayList<>();
        List<MultiGauge.Row<?>> lags = new ArrayList<>();
        for (Partition partition : partitions) {
            Tags topic = Tags.of("topic", partition.topic(), "partition", "" + partition.number());
            Tags group = topic.and("group", partition.group());
            starts.add(MultiGauge.Row.of(topic, partition.start()));
            ends.add(MultiGauge.Row.of(topic, partition.end()));
            lags.add(MultiGauge.Row.of(group, partition.lag()));
            if (partition.committed() != null) {
                commits.add(MultiGauge.Row.of(group, partition.committed()));
            }
        }
        start.register(starts, true);
        end.register(ends, true);
        committed.register(commits, true);
        lag.register(lags, true);
    }

    private static List<Partition> read(Admin admin) throws Exception {
        Map<TopicPartition, OffsetSpec> earliest = new HashMap<>();
        Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
        for (Topic<?> topic : Topic.ALL) {
            for (int number = 0; number < topic.partitions(); number++) {
                earliest.put(new TopicPartition(topic.name(), number), OffsetSpec.earliest());
                latest.put(new TopicPartition(topic.name(), number), OffsetSpec.latest());
            }
        }
        // Committed offsets first: read last, they could be ahead of the end offsets.
        Map<String, Map<TopicPartition, OffsetAndMetadata>> commits = new HashMap<>();
        for (Topic<?> topic : Topic.ALL) {
            commits.put(topic.group(), admin.listConsumerGroupOffsets(topic.group()).partitionsToOffsetAndMetadata().get());
        }
        Map<TopicPartition, ListOffsetsResultInfo> starts = admin.listOffsets(earliest).all().get();
        Map<TopicPartition, ListOffsetsResultInfo> ends = admin.listOffsets(latest).all().get();

        List<Partition> result = new ArrayList<>();
        for (Topic<?> topic : Topic.ALL) {
            for (int number = 0; number < topic.partitions(); number++) {
                TopicPartition partition = new TopicPartition(topic.name(), number);
                OffsetAndMetadata commit = commits.get(topic.group()).get(partition);
                result.add(new Partition(topic.name(), topic.group(), number, starts.get(partition).offset(),
                        ends.get(partition).offset(), commit == null ? null : commit.offset()));
            }
        }
        return result;
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
        try {
            connection.close();
        } catch (Exception e) {
            LOG.warn("Closing failed", e);
        }
    }
}
