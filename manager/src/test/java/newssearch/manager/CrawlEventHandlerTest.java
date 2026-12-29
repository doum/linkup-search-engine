package newssearch.manager;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import newssearch.common.ManualTime;
import newssearch.common.MessageHandler.Position;
import newssearch.manager.CrawlStateStore.ActiveOrder;
import newssearch.manager.CrawlStateStore.OrderedUrl;
import newssearch.manager.CrawlStateStore.UrlResult;
import newssearch.manager.CrawlStateStore.UrlState;
import newssearch.proto.v1.CrawlEvent;
import newssearch.proto.v1.OrderCompleted;
import newssearch.proto.v1.OrderFailed;
import newssearch.proto.v1.UrlFailed;
import newssearch.proto.v1.UrlSkipped;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.InOrder;

class CrawlEventHandlerTest {

    private static final Instant NOW = Instant.parse("2026-12-29T10:00:00Z");

    private final CrawlStateStore store = mock(CrawlStateStore.class);
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final CrawlEventHandler handler = new CrawlEventHandler(store, new ManualTime(NOW), metrics);

    @BeforeEach
    void activeOrder() {
        when(store.activeOrder("o1")).thenReturn(Optional.of(new ActiveOrder("o1", "j1", "s1", 2, false)));
    }

    private static CrawlEvent.Builder event(int attempt) {
        return CrawlEvent.newBuilder().setOrderId("o1").setAttempt(attempt);
    }

    private void handle(CrawlEvent.Builder event) {
        handler.handle(event.build(), new Position(0, 0));
    }

    @Test
    void ignoresReplacedCrawlersAndFinishedOrders() {
        handle(event(1).setCompleted(OrderCompleted.getDefaultInstance()));
        handle(event(2).setOrderId("finished").setCompleted(OrderCompleted.getDefaultInstance()));

        verify(store).activeOrder("o1");
        verify(store).activeOrder("finished");
        verifyNoMoreInteractions(store);
    }

    @ParameterizedTest
    @CsvSource({"0, 0, 5", "1, 0, 30", "2, 0, 120", "0, 3600, 60", "1, 60, 30"})
    void waitsLongerAfterEachFailure(int earlierAttempts, int retryAfterSeconds, int expectedMinutes) {
        when(store.unfinishedUrls("o1")).thenReturn(List.of(new OrderedUrl("u1", earlierAttempts)));

        handle(event(2).setUrlFailed(UrlFailed.newBuilder().setUrlId("u1").setHttpStatus(503).setError("busy")
                .setRetryable(true).setRetryAfterS(retryAfterSeconds)));

        verify(store).finishUrl("o1", "u1", new UrlResult(UrlState.RETRY_WAIT, null, null, 503, "busy",
                NOW.plus(Duration.ofMinutes(expectedMinutes))), NOW);
    }

    @ParameterizedTest
    @CsvSource({"3, true", "0, false"})
    void givesUpAfterFourFailuresOrAPermanentOne(int earlierAttempts, boolean retryable) {
        when(store.unfinishedUrls("o1")).thenReturn(List.of(new OrderedUrl("u1", earlierAttempts)));

        handle(event(2).setUrlFailed(UrlFailed.newBuilder().setUrlId("u1").setHttpStatus(404).setError("gone").setRetryable(retryable)));

        verify(store).finishUrl("o1", "u1", new UrlResult(UrlState.DEAD, null, null, 404, "gone", null), NOW);
    }

    @Test
    void retriesUrlsCutOffByAFailedOrder() {
        when(store.unfinishedUrls("o1")).thenReturn(List.of(new OrderedUrl("u1", 0)));

        handle(event(2).setFailed(OrderFailed.newBuilder().setError("crawler stopped")));

        // The order is closed last: a crash in between must leave the event repeatable.
        InOrder inOrder = inOrder(store);
        inOrder.verify(store).finishUrl("o1", "u1", new UrlResult(UrlState.RETRY_WAIT, null, null, 0, "crawler stopped",
                NOW.plus(Duration.ofMinutes(5))), NOW);
        inOrder.verify(store).finishOrder("o1", "crawler stopped", NOW);
        verify(store, never()).failJob(any(), any(), any());
    }

    @Test
    void countsEachResultOnce() {
        when(store.finishUrl(any(), any(), any(), any())).thenReturn(true, false); // the second is a repeated message
        CrawlEvent.Builder skipped = event(2).setUrlSkipped(UrlSkipped.newBuilder().setUrlId("u1").setReason("robots.txt"));

        handle(skipped);
        handle(skipped);

        assertThat(metrics.get("crawl.urls").tags("source", "s1", "result", "skipped").counter().count()).isEqualTo(1);
    }

    @Test
    void failedDiscoveryFailsTheJob() {
        when(store.activeOrder("o1")).thenReturn(Optional.of(new ActiveOrder("o1", "j1", "s1", 2, true)));

        handle(event(2).setFailed(OrderFailed.newBuilder().setError("feed unreachable")));

        verify(store).failJob("j1", "feed unreachable", NOW);
    }
}
