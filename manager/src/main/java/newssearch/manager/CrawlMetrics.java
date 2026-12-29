package newssearch.manager;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MultiGauge;
import io.micrometer.core.instrument.Tags;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Stream;
import newssearch.manager.CrawlAdmin.JobState;
import newssearch.manager.CrawlStateStore.Crawler;
import newssearch.manager.CrawlStateStore.CrawlerState;
import newssearch.manager.CrawlStateStore.OrderState;
import newssearch.manager.CrawlStateStore.Summary;
import newssearch.manager.CrawlStateStore.UrlState;

/** Publishes the crawl state. {@link #update} is called every few seconds. */
final class CrawlMetrics {

    private final CrawlStateStore store;
    private final CrawlMonitor monitor;
    private final Clock clock;
    private final MultiGauge orders;
    private final MultiGauge jobs;
    private final MultiGauge urls;
    private final MultiGauge lastSuccess;
    private final MultiGauge up;
    private final MultiGauge heartbeatAge;
    private final MultiGauge missed;
    private volatile int unsent;

    CrawlMetrics(CrawlStateStore store, CrawlMonitor monitor, Clock clock, MeterRegistry registry) {
        this.store = store;
        this.monitor = monitor;
        this.clock = clock;
        this.orders = MultiGauge.builder("crawl.active.orders").register(registry);
        this.jobs = MultiGauge.builder("crawl.jobs").register(registry);
        this.urls = MultiGauge.builder("crawl.open.urls").register(registry);
        this.lastSuccess = MultiGauge.builder("crawl.source.last.success.age").baseUnit("seconds").register(registry);
        this.up = MultiGauge.builder("crawler.up").register(registry);
        this.heartbeatAge = MultiGauge.builder("crawler.heartbeat.age").baseUnit("seconds").register(registry);
        this.missed = MultiGauge.builder("crawler.missed.heartbeats").register(registry);
        Gauge.builder("crawl.outbox.unsent", () -> unsent).register(registry);
    }

    void update() {
        Instant now = clock.instant();
        Summary summary = store.summary();
        orders.register(rows(OrderState.values(), summary.activeOrders()), true);
        jobs.register(rows(JobState.values(), summary.jobs()), true);
        urls.register(rows(UrlState.values(), summary.openUrls()), true);
        unsent = summary.unsentMessages();
        List<MultiGauge.Row<?>> ages = new ArrayList<>();
        summary.lastSuccess().forEach((source, at) ->
                ages.add(MultiGauge.Row.of(Tags.of("source", source), Duration.between(at, now).toSeconds())));
        lastSuccess.register(ages, true);

        List<MultiGauge.Row<?>> states = new ArrayList<>();
        List<MultiGauge.Row<?>> heartbeats = new ArrayList<>();
        List<MultiGauge.Row<?>> misses = new ArrayList<>();
        for (Crawler crawler : store.crawlers()) {
            if (crawler.state() == CrawlerState.STOPPED) {
                continue; // not expected to answer
            }
            Tags name = Tags.of("crawler", crawler.name());
            states.add(MultiGauge.Row.of(name, crawler.state() == CrawlerState.ALIVE ? 1 : 0));
            heartbeats.add(MultiGauge.Row.of(name, Duration.between(crawler.lastHeartbeatAt(), now).toSeconds()));
            misses.add(MultiGauge.Row.of(name, monitor.missedHeartbeats(crawler, now)));
        }
        up.register(states, true);
        heartbeatAge.register(heartbeats, true);
        missed.register(misses, true);
    }

    /** States that nothing is in are shown as 0. */
    private static List<MultiGauge.Row<?>> rows(Enum<?>[] states, Map<String, Integer> counts) {
        List<MultiGauge.Row<?>> rows = new ArrayList<>();
        Stream.of(states).forEach(state -> rows.add(MultiGauge.Row.of(
                Tags.of("state", state.name().toLowerCase(Locale.ROOT)), counts.getOrDefault(state.name(), 0))));
        return rows;
    }
}
