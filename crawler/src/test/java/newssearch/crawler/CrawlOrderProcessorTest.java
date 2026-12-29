package newssearch.crawler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import newssearch.common.EventPublisher;
import newssearch.common.InMemoryObjectStore;
import newssearch.common.ManualTime;
import newssearch.common.MessageHandler.Position;
import newssearch.common.RecordingPublisher;
import newssearch.common.Sleeper;
import newssearch.common.Times;
import newssearch.proto.v1.CrawlEvent;
import newssearch.proto.v1.CrawlOrder;
import newssearch.proto.v1.FetchWork;
import newssearch.proto.v1.UrlRef;
import org.junit.jupiter.api.Test;

class CrawlOrderProcessorTest {

    private static final CrawlOrder ORDER = CrawlOrder.newBuilder().setOrderId("o1").setSourceId("news").setMinDelayMs(1000)
            .setFetch(FetchWork.newBuilder().addUrls(UrlRef.newBuilder().setUrlId("a").setUrl("https://news.example/a"))).build();

    private final ManualTime time = new ManualTime(Instant.EPOCH);

    private CrawlOrderProcessor processor(EventPublisher publisher, Sleeper sleeper) {
        return processor(publisher, sleeper, 1);
    }

    private CrawlOrderProcessor processor(EventPublisher publisher, Sleeper sleeper, int slots) {
        SimpleMeterRegistry metrics = new SimpleMeterRegistry();
        SiteAccess site = new SiteAccess(new FakePageFetcher(time), "bot", time, sleeper, metrics);
        return new CrawlOrderProcessor(
                new OrderRunner(site, mock(ArticleParser.class), new InMemoryObjectStore(), publisher, time, "c", metrics), slots, time, metrics);
    }

    @Test
    void stopsTakingOrdersWhileFullAndReportsWhenStopped() throws Exception {
        RecordingPublisher publisher = new RecordingPublisher();
        CrawlOrderProcessor processor = processor(publisher, duration -> Thread.sleep(60_000));

        processor.handle(ORDER, new Position(0, 0));
        assertThat(processor.ready()).isFalse();
        processor.close();

        assertThat(processor.ready()).isTrue();
        assertThat(publisher.sent()).extracting(sent -> ((CrawlEvent) sent.message()).getEventCase())
                .containsExactly(CrawlEvent.EventCase.STARTED, CrawlEvent.EventCase.FAILED);
    }

    @Test
    void doesNotRunAnOrderThatItCouldNotReport() throws Exception {
        RecordingPublisher publisher = new RecordingPublisher();
        publisher.failWith(new IllegalStateException("Kafka is down"));
        try (CrawlOrderProcessor processor = processor(publisher, Sleeper.SYSTEM)) {
            assertThatThrownBy(() -> processor.handle(ORDER, new Position(0, 0))).isInstanceOf(IOException.class);
            assertThat(processor.ready()).isTrue();
        }
    }

    private static void hang(Duration duration) throws InterruptedException {
        Thread.sleep(60_000);
    }

    private static void await(java.util.function.BooleanSupplier condition) throws InterruptedException {
        for (int i = 0; i < 500 && !condition.getAsBoolean(); i++) {
            Thread.sleep(10);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }

    @Test
    void dropsExpiredOrders() throws Exception {
        RecordingPublisher publisher = new RecordingPublisher();
        try (CrawlOrderProcessor processor = processor(publisher, Sleeper.SYSTEM)) {
            processor.handle(ORDER.toBuilder().setExpiresAt(Times.toProto(time.instant().minusSeconds(1))).build(), new Position(0, 0));
        }
        assertThat(publisher.sent()).isEmpty();
    }

    @Test
    void stopsOnlyOrdersWithoutProgress() throws Exception {
        try (CrawlOrderProcessor processor = processor(new RecordingPublisher(), CrawlOrderProcessorTest::hang)) {
            processor.handle(ORDER, new Position(0, 0));
            time.advance(CrawlOrderProcessor.PROGRESS_LIMIT);
            processor.stopStuckOrders();
            assertThat(processor.runningOrders()).hasSize(1);

            time.advance(Duration.ofSeconds(1));
            processor.stopStuckOrders();

            await(processor::ready);
            assertThat(processor.runningOrders()).isEmpty();
        }
    }

    @Test
    void ignoresASecondCopyOfARunningOrder() throws Exception {
        RecordingPublisher publisher = new RecordingPublisher();
        try (CrawlOrderProcessor processor = processor(publisher, CrawlOrderProcessorTest::hang, 2)) {
            processor.handle(ORDER, new Position(0, 0));
            processor.handle(ORDER, new Position(0, 1));

            assertThat(processor.runningOrders()).hasSize(1);
            assertThat(processor.ready()).isTrue();
            assertThat(publisher.sent()).extracting(sent -> ((CrawlEvent) sent.message()).getEventCase())
                    .containsExactly(CrawlEvent.EventCase.STARTED);
        }
    }

    @Test
    void aRepeatedOrderReplacesTheEarlierAttempt() throws Exception {
        try (CrawlOrderProcessor processor = processor(new RecordingPublisher(), CrawlOrderProcessorTest::hang, 3)) {
            processor.handle(ORDER.toBuilder().setAttempt(1).build(), new Position(0, 0));
            processor.handle(ORDER.toBuilder().setAttempt(2).build(), new Position(0, 1));
            processor.handle(ORDER.toBuilder().setOrderId("other").build(), new Position(0, 2));

            await(processor::ready); // the first attempt has ended
            assertThat(processor.runningOrders()).extracting(CrawlOrder::getOrderId).containsExactlyInAnyOrder("o1", "other");
            assertThat(processor.runningOrders()).filteredOn(order -> order.getOrderId().equals("o1"))
                    .singleElement().extracting(CrawlOrder::getAttempt).isEqualTo(2);
        }
    }
}
