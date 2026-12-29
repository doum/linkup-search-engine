package newssearch.manager;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.function.BooleanSupplier;
import newssearch.manager.CrawlStateStore.ActiveOrder;
import newssearch.manager.CrawlStateStore.Crawler;
import newssearch.manager.CrawlStateStore.CrawlerState;
import newssearch.manager.CrawlStateStore.OrderState;
import newssearch.manager.CrawlStateStore.WatchedOrder;
import newssearch.manager.CrawlerRespawner.Outcome;
import newssearch.proto.v1.CrawlOrder;
import newssearch.proto.v1.DiscoverWork;
import newssearch.proto.v1.FetchWork;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Notices crawlers that died and orders that are stuck. A slow site is neither: its crawler keeps sending
 * heartbeats and its order keeps making progress. {@link #check} is called about every second.
 */
public final class CrawlMonitor {

    private static final Logger LOG = LoggerFactory.getLogger(CrawlMonitor.class);

    /** After this many heartbeats in a row are missing, the crawler is replaced. */
    static final int MISSED_HEARTBEATS = 3;
    static final int MAX_ATTEMPTS = 3;
    static final Duration STALLED_AFTER = Duration.ofMinutes(10);
    static final Duration REISSUED_AFTER = Duration.ofMinutes(15);
    /** For an order whose crawler died before its first heartbeat. */
    private static final Duration DEFAULT_INTERVAL = Duration.ofMinutes(5);
    /** If checks are this far apart, the computer was asleep. */
    private static final Duration MAX_GAP = Duration.ofMinutes(1);

    private static final String NOT_STARTED = "not started";
    private static final String RESTARTED = "crawler restarted";
    private static final String LOST = "crawler lost";
    private static final String NO_PROGRESS = "no progress";
    private static final List<String> REASONS = List.of(NOT_STARTED, RESTARTED, LOST, NO_PROGRESS);

    private final CrawlStateStore store;
    private final CrawlEventHandler events;
    private final CrawlerRespawner respawner;
    private final BooleanSupplier kafka;
    private final Clock clock;
    private final MeterRegistry metrics;
    /** Silence only counts from here: before, heartbeats may have been sent but not received. */
    private Instant watchingSince;
    private Instant lastCheck;

    public CrawlMonitor(CrawlStateStore store, CrawlEventHandler events, CrawlerRespawner respawner, BooleanSupplier kafka,
            Clock clock, MeterRegistry metrics) {
        this.store = store;
        this.events = events;
        this.respawner = respawner;
        this.kafka = kafka;
        this.clock = clock;
        this.metrics = metrics;
        this.watchingSince = clock.instant();
        this.lastCheck = watchingSince;
        // Prometheus can't see the first event of a counter that appears with it, so they all start at 0.
        for (String reason : REASONS) {
            metrics.counter("crawl.orders.reissued", "reason", reason);
            metrics.counter("crawl.orders.abandoned", "reason", reason);
        }
    }

    public void check() throws InterruptedException {
        Instant now = clock.instant();
        boolean connected = kafka.getAsBoolean();
        if (!connected || Duration.between(lastCheck, now).compareTo(MAX_GAP) > 0) {
            watchingSince = now;
        }
        if (connected) {
            for (Crawler crawler : store.crawlers()) {
                respawns(crawler, "respawned");
                respawns(crawler, "failed");
                // A process that was just respawned gets the same time as any other.
                Instant since = latest(crawler.lastRespawnAt(), latest(crawler.lastHeartbeatAt(), watchingSince));
                if (crawler.state() != CrawlerState.STOPPED && missedHeartbeats(crawler, since, now) >= MISSED_HEARTBEATS) {
                    replace(crawler, now);
                }
            }
            for (WatchedOrder order : store.watchedOrders()) {
                check(order, now);
            }
        }
        lastCheck = clock.instant();
    }

    /** How many heartbeats in a row should have arrived but didn't. */
    int missedHeartbeats(Crawler crawler, Instant now) {
        return missedHeartbeats(crawler, latest(crawler.lastHeartbeatAt(), watchingSince), now);
    }

    private static int missedHeartbeats(Crawler crawler, Instant since, Instant now) {
        return (int) (Duration.between(since, now).toMillis() / Math.max(1, crawler.interval().toMillis()));
    }

    private void replace(Crawler crawler, Instant now) throws InterruptedException {
        LOG.error("{} missed {} heartbeats, the last one came at {}: replacing it", crawler.name(), MISSED_HEARTBEATS,
                crawler.lastHeartbeatAt());
        store.markLost(crawler.name(), now);
        try {
            Outcome outcome = respawner.respawn(crawler.name());
            if (outcome == Outcome.STOPPED_ON_PURPOSE) {
                LOG.info("{} was stopped on purpose, so it stays stopped", crawler.name());
                store.markStopped(crawler.name());
            } else {
                LOG.info("Respawned {}", crawler.name());
                respawns(crawler, "respawned").increment();
            }
        } catch (IOException e) {
            LOG.error("Could not respawn {}, trying again after {} more missed heartbeats", crawler.name(), MISSED_HEARTBEATS, e);
            respawns(crawler, "failed").increment();
        }
    }

    private Counter respawns(Crawler crawler, String result) {
        return metrics.counter("crawler.respawns", "crawler", crawler.name(), "result", result);
    }

    private void check(WatchedOrder order, Instant now) {
        if (order.state() == OrderState.ORDERED) {
            if (now.isAfter(order.expiresAt())) {
                reissue(order, NOT_STARTED, now);
            }
            return;
        }
        if (order.crawlerId() == null) {
            reissue(order, RESTARTED, now);
            return;
        }
        Duration interval = order.heartbeatInterval() == null ? DEFAULT_INTERVAL : order.heartbeatInterval();
        Duration idle = Duration.between(latest(order.lastProgressAt(), watchingSince), now);
        if (Duration.between(latest(order.lastHeartbeatAt(), watchingSince), now)
                .compareTo(interval.multipliedBy(MISSED_HEARTBEATS)) >= 0) {
            reissue(order, LOST, now);
        } else if (idle.compareTo(REISSUED_AFTER) >= 0) {
            reissue(order, NO_PROGRESS, now);
        } else if (idle.compareTo(STALLED_AFTER) >= 0 && order.state() == OrderState.RUNNING) {
            LOG.warn("Order {} of {} made no progress since {}", order.id(), order.sourceId(), order.lastProgressAt());
            store.markStalled(order.id());
        }
    }

    private void reissue(WatchedOrder order, String reason, Instant now) {
        if (order.attempt() >= MAX_ATTEMPTS) {
            events.finish(new ActiveOrder(order.id(), order.jobId(), order.sourceId(), order.attempt(), order.discovery()),
                    "Gave up after " + MAX_ATTEMPTS + " attempts: " + reason, now);
            metrics.counter("crawl.orders.abandoned", "reason", reason).increment();
            return;
        }
        CrawlOrder.Builder next = CrawlOrder.newBuilder().setOrderId(order.id()).setAttempt(order.attempt() + 1)
                .setJobId(order.jobId()).setSourceId(order.sourceId()).setExpiresAt(CrawlScheduler.expiry(now))
                .setMinDelayMs(order.minDelayMs()).addAllAllowedDomains(order.allowedDomains());
        if (order.discovery()) {
            next.setDiscover(DiscoverWork.newBuilder().addAllFeeds(store.feeds(order.sourceId(), order.mode())));
        } else {
            next.setFetch(FetchWork.newBuilder().addAllUrls(store.remainingUrls(order.id())));
        }
        if (store.reissueOrder(next.build(), now)) {
            LOG.warn("Order {} of {}: {}, sending attempt {}", order.id(), order.sourceId(), reason, next.getAttempt());
            metrics.counter("crawl.orders.reissued", "reason", reason).increment();
        }
    }

    private static Instant latest(Instant a, Instant b) {
        return a == null || a.isBefore(b) ? b : a;
    }
}
