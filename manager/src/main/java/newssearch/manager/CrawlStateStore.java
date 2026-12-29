package newssearch.manager;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import newssearch.manager.CrawlAdmin.Job;
import newssearch.manager.CrawlAdmin.Mode;
import newssearch.manager.CrawlAdmin.Source;
import newssearch.proto.v1.CrawlOrder;
import newssearch.proto.v1.Feed;
import newssearch.proto.v1.UrlRef;

/**
 * The durable crawl state. Each method is one transaction. Methods that record events do nothing when
 * the event was already recorded, because messages can arrive twice.
 */
public interface CrawlStateStore {

    // ---------- sources ----------

    /** Adds and updates sources. Those no longer configured are disabled. */
    void saveSources(List<SourceConfig> sources, Instant now);

    List<Source> sources();

    /** False if the source is unknown. */
    boolean setEnabled(String sourceId, boolean enabled);

    record DueSource(String id, int intervalSeconds) {}

    /** Enabled sources whose next run has come, most important first. */
    List<DueSource> dueSources(Instant now);

    void setNextRun(String sourceId, Instant at);

    List<Feed> feeds(String sourceId, Mode mode);

    void saveFeedState(String sourceId, Feed feed, Instant now);

    // ---------- jobs ----------

    /** Also takes over the source's URLs that are due for another try. False if this mode is already running. */
    boolean createJob(String jobId, String sourceId, Mode mode, Instant now);

    record WaitingJob(String id, String sourceId, Mode mode, boolean discoveryDone, int minDelayMs,
            List<String> allowedDomains) {}

    /** At most one running job for each source that has no active order; incremental jobs go first. */
    List<WaitingJob> jobsWaitingForOrder();

    void failJob(String jobId, String error, Instant now);

    /** Closes jobs with nothing left to do. */
    void closeFinishedJobs(Instant now);

    List<Job> jobs(String sourceId, int limit);

    Optional<Job> job(String jobId);

    // ---------- orders ----------

    /** Saves the order together with the message that sends it, and marks its URLs as ordered. */
    void createOrder(CrawlOrder order, Instant now);

    record ActiveOrder(String id, String jobId, String sourceId, int attempt, boolean discovery) {}

    /** Empty if the order is unknown or finished. */
    Optional<ActiveOrder> activeOrder(String orderId);

    void startOrder(String orderId, String crawlerId, Instant now);

    /** Notes that the order got further, if only by finding nothing new. */
    void recordProgress(String orderId, Instant now);

    enum OrderState { ORDERED, RUNNING, STALLED }

    /** @param crawlerId null if no crawler is working on it: not started yet, or its crawler was restarted
     *  @param lastHeartbeatAt null until it is started
     *  @param lastProgressAt null until it is started
     *  @param heartbeatInterval null if its crawler has not sent a heartbeat yet */
    record WatchedOrder(String id, String jobId, String sourceId, Mode mode, boolean discovery, OrderState state,
            int attempt, String crawlerId, Instant expiresAt, Instant lastHeartbeatAt, Instant lastProgressAt,
            Duration heartbeatInterval, int minDelayMs, List<String> allowedDomains) {}

    List<WatchedOrder> watchedOrders();

    void markStalled(String orderId);

    /** The order's URLs without a result, to be ordered again. */
    List<UrlRef> remainingUrls(String orderId);

    /** Saves the next attempt together with its message. False if the order ended or changed in the meantime. */
    boolean reissueOrder(CrawlOrder order, Instant now);

    /** Does nothing if it has already ended. @param error null if it succeeded */
    void finishOrder(String orderId, String error, Instant now);

    // ---------- URLs ----------

    /** Adds new URLs, and those modified since they were fetched. Returns how many. */
    int addUrls(String jobId, String sourceId, List<UrlRef> urls, Instant now);

    /** The newest articles first. */
    List<UrlRef> pendingUrls(String jobId, int limit);

    enum UrlState { PENDING, ORDERED, FETCHED, SKIPPED, RETRY_WAIT, DEAD }

    record OrderedUrl(String id, int attempts) {}

    /** The order's URLs without a result. */
    List<OrderedUrl> unfinishedUrls(String orderId);

    /** @param nextAttemptAt only for RETRY_WAIT
     *  @param httpStatus 0 if there was no response */
    record UrlResult(UrlState state, String docId, String contentHash, int httpStatus, String error,
            Instant nextAttemptAt) {}

    /** False if it already had a result. */
    boolean finishUrl(String orderId, String urlId, UrlResult result, Instant now);

    // ---------- crawlers ----------

    enum CrawlerState { ALIVE, LOST, STOPPED }

    /** @param lastRespawnAt null if it never was */
    record Crawler(String name, CrawlerState state, Duration interval, Instant lastHeartbeatAt, Instant lastRespawnAt) {}

    record OrderAttempt(String orderId, int attempt) {}

    record CrawlerHeartbeat(String name, String instanceId, Duration interval, List<OrderAttempt> orders,
            boolean stopping, Instant sentAt) {}

    /**
     * Notes that the crawler and its orders are alive. If the crawler was restarted, the orders of its
     * previous run lose their crawler. Heartbeats older than the last one are ignored.
     */
    void recordHeartbeat(CrawlerHeartbeat heartbeat, Instant now);

    List<Crawler> crawlers();

    void markLost(String crawler, Instant respawnAt);

    void markStopped(String crawler);

    // ---------- monitoring ----------

    /** @param activeOrders by state
     *  @param jobs by state
     *  @param openUrls URLs of running jobs, by state
     *  @param lastSuccess when each source last completed a job; sources without one are missing */
    record Summary(Map<String, Integer> activeOrders, Map<String, Integer> jobs, Map<String, Integer> openUrls,
            Map<String, Instant> lastSuccess, int unsentMessages) {}

    Summary summary();

    // ---------- outgoing messages ----------

    record Outgoing(long id, String key, CrawlOrder order) {}

    List<Outgoing> unsent(int limit);

    void markSent(long id, Instant now);
}
