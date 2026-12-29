package newssearch.common;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.ArrayList;
import java.util.List;
import newssearch.common.KafkaOffsets.Partition;
import org.junit.jupiter.api.Test;

class KafkaOffsetsTest {

    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();

    private double value(String metric, String partition) {
        return metrics.get(metric).tag("partition", partition).gauge().value();
    }

    @Test
    void comparesCommittedWithExistingMessages() {
        new KafkaOffsets(() -> List.of(
                new Partition("orders", "workers", 0, 10, 50, 45L),
                new Partition("orders", "workers", 1, 10, 50, null), // never committed: everything is left
                new Partition("orders", "workers", 2, 10, 50, 3L)), // committed, but since deleted by retention
                metrics, () -> { }).update();

        assertThat(value("kafka.partition.start.offset", "0")).isEqualTo(10);
        assertThat(value("kafka.partition.end.offset", "0")).isEqualTo(50);
        assertThat(value("kafka.group.committed.offset", "0")).isEqualTo(45);
        assertThat(value("kafka.group.lag", "0")).isEqualTo(5);
        assertThat(value("kafka.group.lag", "1")).isEqualTo(40);
        assertThat(value("kafka.group.lag", "2")).isEqualTo(40);
        assertThat(metrics.find("kafka.group.committed.offset").tag("partition", "1").gauge()).isNull();
    }

    @Test
    void showsAGapInsteadOfOldNumbersWhileKafkaIsDown() {
        List<Partition> partitions = new ArrayList<>(List.of(new Partition("orders", "workers", 0, 0, 5, 5L)));
        KafkaOffsets offsets = new KafkaOffsets(() -> {
            if (partitions.isEmpty()) {
                throw new IllegalStateException("Kafka is down");
            }
            return partitions;
        }, metrics, () -> { });
        offsets.update();
        partitions.clear();

        offsets.update();

        assertThat(metrics.find("kafka.group.lag").gauges()).isEmpty();
    }
}
