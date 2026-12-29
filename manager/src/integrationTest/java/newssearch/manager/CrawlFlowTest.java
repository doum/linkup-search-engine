package newssearch.manager;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import newssearch.common.ManualTime;
import newssearch.common.MessageHandler.Position;
import newssearch.common.RecordingPublisher;
import newssearch.common.Times;
import newssearch.manager.CrawlAdmin.AlreadyRunningException;
import newssearch.manager.CrawlAdmin.Job;
import newssearch.manager.CrawlAdmin.JobState;
import newssearch.manager.CrawlAdmin.Mode;
import newssearch.manager.CrawlAdmin.NoFeedsException;
import newssearch.manager.CrawlAdmin.UnknownSourceException;
import newssearch.manager.CrawlStateStore.CrawlerState;
import newssearch.manager.CrawlStateStore.OrderState;
import newssearch.manager.CrawlerRespawner.Outcome;
import newssearch.proto.v1.ActiveOrder;
import newssearch.proto.v1.CrawlEvent;
import newssearch.proto.v1.CrawlOrder;
import newssearch.proto.v1.Feed;
import newssearch.proto.v1.Heartbeat;
import newssearch.proto.v1.OrderCompleted;
import newssearch.proto.v1.OrderFailed;
import newssearch.proto.v1.OrderStarted;
import newssearch.proto.v1.UrlFailed;
import newssearch.proto.v1.UrlFetched;
import newssearch.proto.v1.UrlRef;
import newssearch.proto.v1.UrlSkipped;
import newssearch.proto.v1.UrlsDiscovered;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The manager's logic against a real SQLite file, with the crawler played by the test. */
class CrawlFlowTest {

    private static final String FEED = "https://news.example/feed";

    @TempDir Path folder;
    private final ManualTime time = new ManualTime(Instant.parse("2026-12-29T10:00:00Z"));
    private final RecordingPublisher publisher = new RecordingPublisher();
    private final AtomicInteger ids = new AtomicInteger();
    private SqliteCrawlStateStore store;
    private CrawlScheduler scheduler;
    private CrawlEventHandler handler;
    private StoredCrawlAdmin admin;
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private CrawlerRespawner respawner;
    private CrawlMonitor monitor;
    private boolean kafkaUp = true;

    @BeforeEach
    void open() throws Exception {
        store = new SqliteCrawlStateStore(folder.resolve("crawl.db"));
        store.saveSources(List.of(source("news")), time.instant());
        scheduler = new CrawlScheduler(store, publisher, time, () -> "id" + ids.incrementAndGet());
        handler = new CrawlEventHandler(store, time, metrics);
        respawner = mock(CrawlerRespawner.class);
        when(respawner.respawn(any())).thenReturn(Outcome.RESPAWNED);
        monitor = new CrawlMonitor(store, handler, respawner, () -> kafkaUp, time, metrics);
        admin = new StoredCrawlAdmin(store, time, () -> "manual" + ids.incrementAndGet());
    }

    @AfterEach
    void close() {
        store.close();
    }

    private static SourceConfig source(String id) {
        return new SourceConfig(id, "News", List.of("news.example"), 5, 15, 1,
                List.of(new SourceConfig.FeedConfig(FEED, SourceConfig.FeedKind.RSS, Mode.INCREMENTAL)));
    }

    private CrawlOrder lastOrder() {
        return (CrawlOrder) publisher.sent().getLast().message();
    }

    private void report(CrawlOrder order, CrawlEvent.Builder event) {
        CrawlEvent complete = event.setOrderId(order.getOrderId()).setAttempt(order.getAttempt()).setJobId(order.getJobId()).build();
        handler.handle(complete, new Position(0, 0));
        handler.handle(complete, new Position(0, 0)); // every message may arrive twice
    }

    private UrlRef url(String id, String modifiedAt) {
        return UrlRef.newBuilder().setUrlId(id).setUrl("https://news.example/" + id)
                .setModifiedAt(Times.toProto(Instant.parse(modifiedAt))).build();
    }

    /** Runs a discovery that finds these URLs, and returns the order that follows. */
    private CrawlOrder discover(UrlRef... urls) throws Exception {
        scheduler.tick();
        CrawlOrder order = lastOrder();
        assertThat(order.hasDiscover()).isTrue();
        report(order, CrawlEvent.newBuilder().setStarted(OrderStarted.getDefaultInstance()));
        report(order, CrawlEvent.newBuilder().setDiscovered(UrlsDiscovered.newBuilder().addAllUrls(List.of(urls))
                .setFeed(Feed.newBuilder().setUrl(FEED).setEtag("v1"))));
        report(order, CrawlEvent.newBuilder().setCompleted(OrderCompleted.getDefaultInstance()));
        scheduler.tick();
        return lastOrder();
    }

    private Job latestJob() {
        return admin.jobs(null, 1).getFirst();
    }

    @Test
    void runsAJobFromFeedToFinish() throws Exception {
        CrawlOrder order = discover(url("a", "2026-12-28T00:00:00Z"), url("b", "2026-12-29T00:00:00Z"), url("c", "2026-12-27T00:00:00Z"));

        assertThat(order.getFetch().getUrlsList()).extracting(UrlRef::getUrlId).containsExactly("b", "a", "c");
        assertThat(order.getAllowedDomainsList()).containsExactly("news.example");
        report(order, CrawlEvent.newBuilder().setUrlFetched(UrlFetched.newBuilder().setUrlId("a").setDocId("d").setHttpStatus(200)));
        report(order, CrawlEvent.newBuilder().setUrlSkipped(UrlSkipped.newBuilder().setUrlId("b").setReason("robots.txt")));
        report(order, CrawlEvent.newBuilder().setUrlFailed(UrlFailed.newBuilder().setUrlId("c").setHttpStatus(404).setError("Not found")));
        assertThat(latestJob().state()).isEqualTo(JobState.RUNNING);
        assertThat(latestJob().urlsFetched()).isEqualTo(1);
        report(order, CrawlEvent.newBuilder().setCompleted(OrderCompleted.getDefaultInstance()));
        scheduler.tick();

        Job job = latestJob();
        assertThat(job.state()).isEqualTo(JobState.PARTIAL);
        assertThat(List.of(job.urlsFetched(), job.urlsSkipped(), job.urlsFailed())).containsExactly(1, 1, 1);
        assertThat(publisher.sent()).hasSize(2); // one discovery, one fetch
    }

    @Test
    void nextRunSendsTheEtagAndFetchesOnlyChanges() throws Exception {
        CrawlOrder first = discover(url("a", "2026-12-28T00:00:00Z"), url("b", "2026-12-28T00:00:00Z"));
        for (String id : List.of("a", "b")) {
            report(first, CrawlEvent.newBuilder().setUrlFetched(UrlFetched.newBuilder().setUrlId(id)));
        }
        report(first, CrawlEvent.newBuilder().setCompleted(OrderCompleted.getDefaultInstance()));
        scheduler.tick();
        assertThat(latestJob().state()).isEqualTo(JobState.SUCCEEDED);
        time.advance(Duration.ofMinutes(15));

        CrawlOrder second = discover(url("a", "2026-12-28T00:00:00Z"), url("b", "2026-12-29T09:00:00Z"), url("c", "2026-12-29T09:00:00Z"));

        CrawlOrder discovery = (CrawlOrder) publisher.sent().get(2).message();
        assertThat(discovery.getDiscover().getFeeds(0).getEtag()).isEqualTo("v1");
        assertThat(second.getFetch().getUrlsList()).extracting(UrlRef::getUrlId).containsExactlyInAnyOrder("b", "c");
    }

    @Test
    void failedPagesJoinTheNextJobOnceDue() throws Exception {
        CrawlOrder first = discover(url("a", "2026-12-28T00:00:00Z"));
        report(first, CrawlEvent.newBuilder().setUrlFailed(UrlFailed.newBuilder().setUrlId("a").setError("timeout").setRetryable(true)));
        report(first, CrawlEvent.newBuilder().setCompleted(OrderCompleted.getDefaultInstance()));
        scheduler.tick();
        time.advance(Duration.ofMinutes(15));

        assertThat(discover().getFetch().getUrlsList()).extracting(UrlRef::getUrlId).containsExactly("a");
    }

    @Test
    void pagesOfAFailedDiscoveryJoinTheNextJob() throws Exception {
        scheduler.tick();
        CrawlOrder order = lastOrder();
        report(order, CrawlEvent.newBuilder().setDiscovered(UrlsDiscovered.newBuilder().addUrls(url("a", "2026-12-28T00:00:00Z"))
                .setFeed(Feed.newBuilder().setUrl(FEED).setEtag("v1"))));
        report(order, CrawlEvent.newBuilder().setFailed(OrderFailed.newBuilder().setError("stopped")));
        scheduler.tick();
        assertThat(latestJob().state()).isEqualTo(JobState.FAILED);
        time.advance(Duration.ofMinutes(15));

        // The feed didn't change, so it doesn't list the page again.
        assertThat(discover().getFetch().getUrlsList()).extracting(UrlRef::getUrlId).containsExactly("a");
    }

    @Test
    void ordersSurviveAnOutageAndARestart() throws Exception {
        publisher.failWith(new IllegalStateException("Kafka is down"));
        assertThatThrownBy(() -> scheduler.tick()).hasRootCauseMessage("Kafka is down");
        store.close();
        publisher.failWith(null);
        open();

        scheduler.tick();

        assertThat(publisher.sent()).hasSize(1);
        assertThat(lastOrder().hasDiscover()).isTrue();
    }

    @Test
    void eachSourceHasOneActiveOrder() throws Exception {
        for (int i = 0; i < 3; i++) {
            scheduler.tick();
            time.advance(Duration.ofHours(1));
        }
        assertThat(publisher.sent()).hasSize(1);
        assertThat(admin.jobs(null, 10)).hasSize(1);
    }

    @Test
    void operatorsControlSources() throws Exception {
        admin.setEnabled("news", false);
        scheduler.tick();
        assertThat(publisher.sent()).isEmpty();

        assertThat(admin.startJob("news", Mode.INCREMENTAL).state()).isEqualTo(JobState.RUNNING);
        assertThatThrownBy(() -> admin.startJob("news", Mode.INCREMENTAL)).isInstanceOf(AlreadyRunningException.class);
        assertThatThrownBy(() -> admin.startJob("news", Mode.INITIAL)).isInstanceOf(NoFeedsException.class);
        assertThatThrownBy(() -> admin.startJob("other", Mode.INCREMENTAL)).isInstanceOf(UnknownSourceException.class);
    }

    @Test
    void removedSourcesAreDisabled() {
        store.saveSources(List.of(source("other")), time.instant());

        assertThat(admin.sources()).extracting(CrawlAdmin.Source::enabled).containsExactly(false, true);
    }

    @Test
    void refusesASourceWithoutPriority() {
        assertThatThrownBy(() -> new SourceConfig("news", "News", List.of("news.example"), 0, 15, 1, source("news").feeds()))
                .hasMessageContaining("priority");
    }

    @Test
    void readsTheProjectConfiguration() throws Exception {
        assertThat(SourceConfig.read(Path.of("../config/sources.yaml"))).extracting(SourceConfig::id).contains("global-voices");
    }

    // ---------- lost crawlers ----------

    private static final Duration INTERVAL = Duration.ofMinutes(5);

    private void start(CrawlOrder order, String instance) {
        report(order, CrawlEvent.newBuilder().setCrawlerId(instance).setStarted(OrderStarted.getDefaultInstance()));
    }

    private CrawlEvent heartbeat(String instance, boolean stopping, CrawlOrder... orders) {
        Heartbeat.Builder heartbeat = Heartbeat.newBuilder().setCrawlerName("crawler-1").setIntervalS((int) INTERVAL.toSeconds())
                .setStopping(stopping);
        for (CrawlOrder order : orders) {
            heartbeat.addOrders(ActiveOrder.newBuilder().setOrderId(order.getOrderId()).setAttempt(order.getAttempt()));
        }
        return CrawlEvent.newBuilder().setCrawlerId(instance).setOccurredAt(Times.toProto(time.instant())).setHeartbeat(heartbeat).build();
    }

    private void beat(String instance, CrawlOrder... orders) {
        handler.handle(heartbeat(instance, false, orders), new Position(0, 0));
    }

    /** Lets time pass as it does in reality: with a check every second, here every half minute. */
    private void pass(Duration duration) throws Exception {
        for (long i = 0; i < duration.toSeconds() / 30; i++) {
            time.advance(Duration.ofSeconds(30));
            monitor.check();
        }
    }

    private CrawlStateStore.Crawler crawler() {
        return store.crawlers().getFirst();
    }

    @Test
    void replacesACrawlerAfterThreeMissedHeartbeats() throws Exception {
        beat("run1");
        CrawlOrder order = discover(url("a", "2026-12-28T00:00:00Z"), url("b", "2026-12-28T00:00:00Z"));
        start(order, "run1");
        beat("run1", order);
        report(order, CrawlEvent.newBuilder().setUrlFetched(UrlFetched.newBuilder().setUrlId("a")));

        pass(INTERVAL.multipliedBy(3).minusSeconds(30));
        verify(respawner, never()).respawn(any());
        assertThat(monitor.missedHeartbeats(crawler(), time.instant())).isEqualTo(2);
        pass(Duration.ofSeconds(30));

        verify(respawner).respawn("crawler-1");
        assertThat(crawler().state()).isEqualTo(CrawlerState.LOST);
        scheduler.tick();
        CrawlOrder second = lastOrder();
        assertThat(second.getOrderId()).isEqualTo(order.getOrderId());
        assertThat(second.getAttempt()).isEqualTo(2);
        assertThat(second.getFetch().getUrlsList()).extracting(UrlRef::getUrlId).containsExactly("b"); // a is done

        // The first crawler was only cut off, and still reports.
        report(order, CrawlEvent.newBuilder().setCompleted(OrderCompleted.getDefaultInstance()));
        assertThat(latestJob().state()).isEqualTo(JobState.RUNNING);

        beat("run2");
        assertThat(crawler().state()).isEqualTo(CrawlerState.ALIVE);
        start(second, "run2");
        report(second, CrawlEvent.newBuilder().setUrlFetched(UrlFetched.newBuilder().setUrlId("b")));
        report(second, CrawlEvent.newBuilder().setCompleted(OrderCompleted.getDefaultInstance()));
        scheduler.tick();
        assertThat(latestJob().state()).isEqualTo(JobState.SUCCEEDED);
        assertThat(latestJob().urlsFetched()).isEqualTo(2);
    }

    @Test
    void aRestartedCrawlerFreesItsOrdersAtOnce() throws Exception {
        beat("run1");
        CrawlOrder order = discover(url("a", "2026-12-28T00:00:00Z"));
        start(order, "run1");
        CrawlEvent old = heartbeat("run1", false, order);
        time.advance(Duration.ofSeconds(20));

        beat("run2");
        handler.handle(old, new Position(0, 0)); // delivered again: it must not bring back the first run
        monitor.check();
        scheduler.tick();

        assertThat(lastOrder().getAttempt()).isEqualTo(2);
        assertThat(store.watchedOrders()).singleElement().extracting(CrawlStateStore.WatchedOrder::state).isEqualTo(OrderState.ORDERED);
        verify(respawner, never()).respawn(any());
    }

    @Test
    void aSlowSiteIsLeftAloneButAStuckOrderIsNot() throws Exception {
        CrawlOrder order = discover(url("a", "2026-12-28T00:00:00Z"), url("b", "2026-12-28T00:00:00Z"));
        start(order, "run1");
        for (int i = 0; i < 9; i++) { // one page in 9 minutes
            beat("run1", order);
            pass(Duration.ofMinutes(1));
        }
        assertThat(store.watchedOrders().getFirst().state()).isEqualTo(OrderState.RUNNING);
        report(order, CrawlEvent.newBuilder().setUrlFetched(UrlFetched.newBuilder().setUrlId("a")));

        for (int i = 0; i < 10; i++) {
            beat("run1", order);
            pass(Duration.ofMinutes(1));
        }
        assertThat(store.watchedOrders().getFirst().state()).isEqualTo(OrderState.STALLED);
        for (int i = 0; i < 5; i++) {
            beat("run1", order);
            pass(Duration.ofMinutes(1));
        }

        assertThat(store.watchedOrders().getFirst().attempt()).isEqualTo(2);
        verify(respawner, never()).respawn(any()); // the crawler itself is fine
    }

    @Test
    void givesUpAfterThreeAttempts() throws Exception {
        CrawlOrder order = discover(url("a", "2026-12-28T00:00:00Z"));
        for (int attempt = 1; attempt <= 3; attempt++) {
            assertThat(lastOrder().getAttempt()).isEqualTo(attempt);
            pass(CrawlScheduler.ORDER_EXPIRY.plusSeconds(30)); // no crawler takes it
            scheduler.tick();
        }

        assertThat(store.activeOrder(order.getOrderId())).isEmpty();
        assertThat(admin.jobs(null, 10).getLast().state()).isEqualTo(JobState.PARTIAL);
        assertThat(store.summary().openUrls()).doesNotContainKey("ORDERED");
    }

    @Test
    void silenceDoesNotCountWhileTheManagerCouldNotListen() throws Exception {
        beat("run1");
        kafkaUp = false;
        pass(Duration.ofHours(1));
        kafkaUp = true;
        pass(Duration.ofMinutes(14));
        verify(respawner, never()).respawn(any());

        time.advance(Duration.ofHours(8)); // the computer slept
        monitor.check();
        verify(respawner, never()).respawn(any());

        pass(Duration.ofMinutes(15));
        verify(respawner).respawn("crawler-1");
    }

    @Test
    void leavesStoppedCrawlersAlone() throws Exception {
        beat("run1");
        handler.handle(heartbeat("run1", true), new Position(0, 0));
        pass(Duration.ofHours(1));
        verify(respawner, never()).respawn(any());

        beat("run2"); // started, then killed by an operator
        when(respawner.respawn(any())).thenReturn(Outcome.STOPPED_ON_PURPOSE);
        pass(Duration.ofHours(1));
        verify(respawner, times(1)).respawn(any());
        assertThat(crawler().state()).isEqualTo(CrawlerState.STOPPED);
    }

    @Test
    void triesToRespawnAgainIfItDidNotHelp() throws Exception {
        beat("run1");
        when(respawner.respawn(any())).thenThrow(new IOException("no launcher")).thenReturn(Outcome.RESPAWNED);

        pass(Duration.ofMinutes(30));

        verify(respawner, times(2)).respawn("crawler-1");
        assertThat(metrics.get("crawler.respawns").tag("result", "failed").counter().count()).isEqualTo(1);
        assertThat(metrics.get("crawler.respawns").tag("result", "respawned").counter().count()).isEqualTo(1);
    }

    @Test
    void publishesTheState() throws Exception {
        beat("run1");
        start(discover(url("a", "2026-12-28T00:00:00Z"), url("b", "2026-12-28T00:00:00Z")), "run1");
        time.advance(Duration.ofMinutes(6));

        new CrawlMetrics(store, monitor, time, metrics).update();

        assertThat(metrics.get("crawl.active.orders").tag("state", "running").gauge().value()).isEqualTo(1);
        assertThat(metrics.get("crawl.active.orders").tag("state", "stalled").gauge().value()).isZero();
        assertThat(metrics.get("crawl.open.urls").tag("state", "ordered").gauge().value()).isEqualTo(2);
        assertThat(metrics.get("crawler.up").tag("crawler", "crawler-1").gauge().value()).isEqualTo(1);
        assertThat(metrics.get("crawler.heartbeat.age").gauge().value()).isEqualTo(360);
        assertThat(metrics.get("crawler.missed.heartbeats").gauge().value()).isEqualTo(1);
    }
}
