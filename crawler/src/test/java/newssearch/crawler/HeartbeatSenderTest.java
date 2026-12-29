package newssearch.crawler;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import newssearch.common.ManualTime;
import newssearch.common.RecordingPublisher;
import newssearch.proto.v1.CrawlEvent;
import newssearch.proto.v1.CrawlOrder;
import newssearch.proto.v1.Heartbeat;
import org.junit.jupiter.api.Test;

class HeartbeatSenderTest {

    private final ManualTime time = new ManualTime(Instant.EPOCH);
    private final RecordingPublisher publisher = new RecordingPublisher();
    private boolean working = true;
    private final HeartbeatSender sender = new HeartbeatSender(publisher, time, "crawler-1", "id", Duration.ofMinutes(5),
            () -> List.of(CrawlOrder.newBuilder().setOrderId("o1").setAttempt(2).build()), () -> working);

    private Heartbeat last() {
        return ((CrawlEvent) publisher.sent().getLast().message()).getHeartbeat();
    }

    @Test
    void beatsAtOnceAndThenEveryInterval() throws Exception {
        sender.tick();
        assertThat(publisher.sent()).hasSize(1);
        assertThat(last().getCrawlerName()).isEqualTo("crawler-1");
        assertThat(last().getIntervalS()).isEqualTo(300);
        assertThat(last().getOrdersList()).singleElement().satisfies(order -> {
            assertThat(order.getOrderId()).isEqualTo("o1");
            assertThat(order.getAttempt()).isEqualTo(2);
        });

        time.advance(Duration.ofSeconds(299));
        sender.tick();
        assertThat(publisher.sent()).hasSize(1);
        time.advance(Duration.ofSeconds(1));
        sender.tick();
        assertThat(publisher.sent()).hasSize(2);
    }

    @Test
    void triesAgainSoonAfterAFailure() throws Exception {
        publisher.failWith(new IllegalStateException("Kafka is down"));
        sender.tick();
        publisher.failWith(null);

        time.advance(HeartbeatSender.RETRY);
        sender.tick();

        assertThat(publisher.sent()).hasSize(1);
    }

    @Test
    void staysSilentWhenItCannotWork() throws Exception {
        working = false;
        sender.tick();
        assertThat(publisher.sent()).isEmpty();
    }

    @Test
    void saysWhenItIsStopped() throws Exception {
        sender.stopping();
        assertThat(last().getStopping()).isTrue();
    }
}
