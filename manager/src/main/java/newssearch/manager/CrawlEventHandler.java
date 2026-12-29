package newssearch.manager;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import newssearch.common.MessageProcessor;
import newssearch.common.Times;
import newssearch.manager.CrawlStateStore.ActiveOrder;
import newssearch.manager.CrawlStateStore.CrawlerHeartbeat;
import newssearch.manager.CrawlStateStore.OrderAttempt;
import newssearch.manager.CrawlStateStore.OrderedUrl;
import newssearch.manager.CrawlStateStore.UrlResult;
import newssearch.manager.CrawlStateStore.UrlState;
import newssearch.proto.v1.CrawlEvent;
import newssearch.proto.v1.Heartbeat;
import newssearch.proto.v1.UrlFailed;
import newssearch.proto.v1.UrlFetched;
import newssearch.proto.v1.UrlsDiscovered;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Records what crawlers report. */
public final class CrawlEventHandler implements MessageProcessor<CrawlEvent> {

    private static final Logger LOG = LoggerFactory.getLogger(CrawlEventHandler.class);

    /** The wait after the first, second and third failure. A fourth is final. */
    static final List<Duration> RETRY_DELAYS = List.of(Duration.ofMinutes(5), Duration.ofMinutes(30), Duration.ofHours(2));

    private final CrawlStateStore store;
    private final Clock clock;
    private final MeterRegistry metrics;

    public CrawlEventHandler(CrawlStateStore store, Clock clock, MeterRegistry metrics) {
        this.store = store;
        this.clock = clock;
        this.metrics = metrics;
    }

    @Override
    public void handle(CrawlEvent event, Position position) {
        if (event.hasHeartbeat()) {
            heartbeat(event, event.getHeartbeat());
            return;
        }
        Optional<ActiveOrder> active = store.activeOrder(event.getOrderId());
        if (active.isEmpty() || active.get().attempt() != event.getAttempt()) {
            // A repeated message, or a crawler that was replaced by another.
            LOG.info("Ignored {} for inactive order {}", event.getEventCase(), event.getOrderId());
            return;
        }
        ActiveOrder order = active.get();
        Instant now = clock.instant();
        switch (event.getEventCase()) {
            case STARTED -> store.startOrder(order.id(), event.getCrawlerId(), now);
            case DISCOVERED -> discovered(order, event.getDiscovered(), now);
            case URL_FETCHED -> fetched(order, event.getUrlFetched(), now);
            case URL_FAILED -> failed(order, event.getUrlFailed(), now);
            case URL_SKIPPED -> finishUrl(order, event.getUrlSkipped().getUrlId(),
                    new UrlResult(UrlState.SKIPPED, null, null, 0, event.getUrlSkipped().getReason(), null), now);
            case COMPLETED -> finish(order, null, now);
            case FAILED -> finish(order, event.getFailed().getError(), now);
            case HEARTBEAT, EVENT_NOT_SET -> { }
        }
    }

    private void heartbeat(CrawlEvent event, Heartbeat heartbeat) {
        store.recordHeartbeat(new CrawlerHeartbeat(heartbeat.getCrawlerName(), event.getCrawlerId(),
                Duration.ofSeconds(heartbeat.getIntervalS()), heartbeat.getOrdersList().stream()
                        .map(order -> new OrderAttempt(order.getOrderId(), order.getAttempt())).toList(),
                heartbeat.getStopping(), Times.fromProto(event.getOccurredAt())), clock.instant());
        LOG.info("Heartbeat of {}: {} orders{}", heartbeat.getCrawlerName(), heartbeat.getOrdersCount(),
                heartbeat.getStopping() ? ", stopping" : "");
    }

    private void finishUrl(ActiveOrder order, String urlId, UrlResult result, Instant now) {
        if (store.finishUrl(order.id(), urlId, result, now)) {
            results(order, result.state()).increment();
        }
    }

    private Counter results(ActiveOrder order, UrlState result) {
        return metrics.counter("crawl.urls", "source", order.sourceId(), "result", result.name().toLowerCase(Locale.ROOT));
    }

    private void discovered(ActiveOrder order, UrlsDiscovered event, Instant now) {
        int added = store.addUrls(order.jobId(), order.sourceId(), event.getUrlsList(), now);
        store.recordProgress(order.id(), now);
        for (UrlState result : List.of(UrlState.FETCHED, UrlState.SKIPPED, UrlState.RETRY_WAIT, UrlState.DEAD)) {
            results(order, result); // visible as 0 before the first one
        }
        store.saveFeedState(order.sourceId(), event.getFeed(), now);
        LOG.info("Job {}: {} of {} URLs in {} are new", order.jobId(), added, event.getUrlsCount(), event.getFeed().getUrl());
    }

    private void fetched(ActiveOrder order, UrlFetched event, Instant now) {
        finishUrl(order, event.getUrlId(), new UrlResult(UrlState.FETCHED, event.getDocId(),
                event.getContentHash(), event.getHttpStatus(), null, null), now);
    }

    private void failed(ActiveOrder order, UrlFailed event, Instant now) {
        store.unfinishedUrls(order.id()).stream().filter(url -> url.id().equals(event.getUrlId())).findFirst()
                .ifPresent(url -> finishUrl(order, url.id(),
                        event.getRetryable() ? retry(url, event.getHttpStatus(), event.getError(), event.getRetryAfterS(), now)
                                : new UrlResult(UrlState.DEAD, null, null, event.getHttpStatus(), event.getError(), null),
                        now));
    }

    private static UrlResult retry(OrderedUrl url, int httpStatus, String error, int retryAfterSeconds, Instant now) {
        if (url.attempts() >= RETRY_DELAYS.size()) {
            return new UrlResult(UrlState.DEAD, null, null, httpStatus, error, null);
        }
        Duration delay = RETRY_DELAYS.get(url.attempts());
        Duration asked = Duration.ofSeconds(retryAfterSeconds);
        return new UrlResult(UrlState.RETRY_WAIT, null, null, httpStatus, error,
                now.plus(asked.compareTo(delay) > 0 ? asked : delay));
    }

    /** @param error null if it succeeded */
    void finish(ActiveOrder order, String error, Instant now) {
        // Normally none are left: these were cut off when the crawler stopped.
        for (OrderedUrl url : store.unfinishedUrls(order.id())) {
            finishUrl(order, url.id(), retry(url, 0, error == null ? "No result reported" : error, 0, now), now);
        }
        if (error != null) {
            LOG.warn("Order {} of {} failed: {}", order.id(), order.sourceId(), error);
            if (order.discovery()) {
                store.failJob(order.jobId(), error, now);
            }
        }
        // Last, because events for a finished order are ignored.
        store.finishOrder(order.id(), error, now);
    }
}
