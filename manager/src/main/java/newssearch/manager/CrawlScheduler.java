package newssearch.manager;

import com.google.protobuf.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import newssearch.common.EventPublisher;
import newssearch.common.Times;
import newssearch.common.Topic;
import newssearch.manager.CrawlAdmin.Mode;
import newssearch.manager.CrawlStateStore.DueSource;
import newssearch.manager.CrawlStateStore.Outgoing;
import newssearch.manager.CrawlStateStore.WaitingJob;
import newssearch.proto.v1.CrawlOrder;
import newssearch.proto.v1.DiscoverWork;
import newssearch.proto.v1.Feed;
import newssearch.proto.v1.FetchWork;
import newssearch.proto.v1.UrlRef;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Decides what is crawled next. {@link #tick} is called about every second. */
public final class CrawlScheduler {

    private static final Logger LOG = LoggerFactory.getLogger(CrawlScheduler.class);
    static final int URLS_PER_ORDER = 50;
    static final Duration ORDER_EXPIRY = Duration.ofMinutes(30);

    private final CrawlStateStore store;
    private final EventPublisher publisher;
    private final Clock clock;
    private final Supplier<String> ids;

    public CrawlScheduler(CrawlStateStore store, EventPublisher publisher, Clock clock, Supplier<String> ids) {
        this.store = store;
        this.publisher = publisher;
        this.clock = clock;
        this.ids = ids;
    }

    public void tick() throws Exception {
        Instant now = clock.instant();
        for (DueSource source : store.dueSources(now)) {
            // If the previous job is still running, this turn is skipped.
            if (!store.feeds(source.id(), Mode.INCREMENTAL).isEmpty()) {
                store.createJob(ids.get(), source.id(), Mode.INCREMENTAL, now);
            }
            store.setNextRun(source.id(), now.plusSeconds(source.intervalSeconds()));
        }
        for (WaitingJob job : store.jobsWaitingForOrder()) {
            store.createOrder(nextOrder(job, now), now);
        }
        store.closeFinishedJobs(now);
        sendOrders();
    }

    private CrawlOrder nextOrder(WaitingJob job, Instant now) {
        CrawlOrder.Builder order = CrawlOrder.newBuilder().setOrderId(ids.get()).setAttempt(1).setJobId(job.id())
                .setSourceId(job.sourceId()).setExpiresAt(expiry(now))
                .setMinDelayMs(job.minDelayMs()).addAllAllowedDomains(job.allowedDomains());
        if (job.discoveryDone()) {
            List<UrlRef> urls = store.pendingUrls(job.id(), URLS_PER_ORDER);
            LOG.info("Job {} of {}: ordering {} pages", job.id(), job.sourceId(), urls.size());
            order.setFetch(FetchWork.newBuilder().addAllUrls(urls));
        } else {
            List<Feed> feeds = store.feeds(job.sourceId(), job.mode());
            LOG.info("Job {} of {}: reading {} feeds", job.id(), job.sourceId(), feeds.size());
            order.setDiscover(DiscoverWork.newBuilder().addAllFeeds(feeds));
        }
        return order.build();
    }

    /** An order that wasn't started by then is dropped by crawlers and sent again by {@link CrawlMonitor}. */
    static Timestamp expiry(Instant now) {
        return Times.toProto(now.plus(ORDER_EXPIRY));
    }

    /** Orders are saved first and sent from there, so a crash can't lose them. At worst one is sent twice. */
    private void sendOrders() throws Exception {
        for (Outgoing message : store.unsent(100)) {
            publisher.publish(Topic.CRAWL_ORDERS, message.key(), message.order()).get(30, TimeUnit.SECONDS);
            store.markSent(message.id(), clock.instant());
        }
    }
}
