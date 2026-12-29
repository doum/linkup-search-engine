package newssearch.crawler;

import com.google.protobuf.MessageLite;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.zip.GZIPOutputStream;
import newssearch.common.EventPublisher;
import newssearch.common.ObjectStore;
import newssearch.common.Times;
import newssearch.common.Topic;
import newssearch.common.Urls;
import newssearch.crawler.ArticleParser.ParsedArticle;
import newssearch.crawler.PageFetcher.Failure;
import newssearch.crawler.PageFetcher.NotModified;
import newssearch.crawler.PageFetcher.Page;
import newssearch.crawler.PageFetcher.Request;
import newssearch.crawler.SiteAccess.ForbiddenException;
import newssearch.proto.v1.Article;
import newssearch.proto.v1.CrawlEvent;
import newssearch.proto.v1.CrawlOrder;
import newssearch.proto.v1.Feed;
import newssearch.proto.v1.IndexingOrder;
import newssearch.proto.v1.OrderCompleted;
import newssearch.proto.v1.OrderFailed;
import newssearch.proto.v1.OrderStarted;
import newssearch.proto.v1.UrlFailed;
import newssearch.proto.v1.UrlFetched;
import newssearch.proto.v1.UrlRef;
import newssearch.proto.v1.UrlSkipped;
import newssearch.proto.v1.UrlsDiscovered;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Carries out one crawl order and reports every step. */
final class OrderRunner {

    private static final Logger LOG = LoggerFactory.getLogger(OrderRunner.class);
    private static final int URLS_PER_EVENT = 500;
    private static final DateTimeFormatter DAY = DateTimeFormatter.ofPattern("yyyy/MM/dd");

    private final SiteAccess site;
    private final ArticleParser parser;
    private final ObjectStore store;
    private final EventPublisher publisher;
    private final Clock clock;
    private final String crawlerId;
    private final MeterRegistry metrics;

    OrderRunner(SiteAccess site, ArticleParser parser, ObjectStore store, EventPublisher publisher, Clock clock,
            String crawlerId, MeterRegistry metrics) {
        this.site = site;
        this.parser = parser;
        this.store = store;
        this.publisher = publisher;
        this.clock = clock;
        this.crawlerId = crawlerId;
        this.metrics = metrics;
    }

    void reportStarted(CrawlOrder order) throws IOException, InterruptedException {
        report(order, CrawlEvent.newBuilder().setStarted(OrderStarted.getDefaultInstance()));
    }

    /** @param progress called after each finished step, however it ended */
    void run(CrawlOrder order, Runnable progress) {
        try {
            String error = null;
            try {
                if (order.hasDiscover()) {
                    discover(order, progress);
                } else {
                    List.of("fetched", "skipped", "failed").forEach(result -> pages(order, result)); // visible as 0
                    for (UrlRef url : order.getFetch().getUrlsList()) {
                        CrawlEvent.Builder result = crawl(order, url);
                        report(order, result);
                        pages(order, switch (result.getEventCase()) {
                            case URL_FETCHED -> "fetched";
                            case URL_SKIPPED -> "skipped";
                            default -> "failed";
                        }).increment();
                        progress.run();
                    }
                }
            } catch (InterruptedException e) {
                error = "Interrupted: the crawler was stopped, or the order made no progress";
            } catch (IOException | RuntimeException e) {
                LOG.error("Order {} of {} failed", order.getOrderId(), order.getSourceId(), e);
                error = e.toString();
            }
            metrics.counter("crawler.orders", "type", order.hasDiscover() ? "discover" : "fetch",
                    "result", error == null ? "completed" : "failed").increment();
            report(order, error == null ? CrawlEvent.newBuilder().setCompleted(OrderCompleted.getDefaultInstance())
                    : CrawlEvent.newBuilder().setFailed(OrderFailed.newBuilder().setError(error)));
        } catch (InterruptedException | IOException e) {
            LOG.error("Could not report the end of order {}", order.getOrderId(), e);
        }
    }

    private Counter pages(CrawlOrder order, String result) {
        return metrics.counter("crawler.pages", "source", order.getSourceId(), "result", result);
    }

    // ---------- discovery ----------

    private void discover(CrawlOrder order, Runnable progress) throws IOException, InterruptedException {
        String error = "The order has no feeds";
        int succeeded = 0;
        for (Feed feed : order.getDiscover().getFeedsList()) {
            try {
                readFeed(order, feed);
                succeeded++;
            } catch (FeedException e) {
                LOG.warn("Feed {}: {}", feed.getUrl(), e.getMessage());
                error = e.getMessage();
            }
            progress.run();
        }
        if (succeeded == 0) {
            throw new IOException(error);
        }
    }

    private static final class FeedException extends Exception {
        FeedException(String message) {
            super(message);
        }
    }

    private void readFeed(CrawlOrder order, Feed feed) throws FeedException, IOException, InterruptedException {
        if (feed.getKind() != Feed.Kind.KIND_RSS) {
            throw new FeedException("Sitemaps are not supported yet");
        }
        Request request = new Request(URI.create(feed.getUrl()), emptyToNull(feed.getEtag()),
                emptyToNull(feed.getLastModified()), order.getAllowedDomainsList());
        switch (fetch(order, request)) {
            case Failure failure -> throw new FeedException(failure.error());
            case NotModified _ -> report(order, CrawlEvent.newBuilder().setDiscovered(UrlsDiscovered.newBuilder().setFeed(feed)));
            case Page page -> {
                Feed.Builder state = Feed.newBuilder().setUrl(feed.getUrl()).setKind(feed.getKind());
                if (page.etag() != null) {
                    state.setEtag(page.etag());
                }
                if (page.lastModified() != null) {
                    state.setLastModified(page.lastModified());
                }
                List<UrlRef> urls = links(order, page);
                for (int from = 0; from == 0 || from < urls.size(); from += URLS_PER_EVENT) {
                    int to = Math.min(urls.size(), from + URLS_PER_EVENT);
                    // The new state comes last: with it, an interrupted feed would look unchanged next time.
                    report(order, CrawlEvent.newBuilder().setDiscovered(UrlsDiscovered.newBuilder()
                            .setFeed(to == urls.size() ? state.build() : feed).addAllUrls(urls.subList(from, to))));
                }
            }
        }
    }

    private static List<UrlRef> links(CrawlOrder order, Page page) throws FeedException {
        List<FeedParser.Entry> entries;
        try {
            entries = FeedParser.parse(page.body());
        } catch (IOException e) {
            throw new FeedException(e.getMessage());
        }
        return entries.stream().flatMap(entry -> Urls.normalize(entry.url())
                .filter(uri -> Urls.isOn(uri, order.getAllowedDomainsList()))
                .map(uri -> {
                    UrlRef.Builder url = UrlRef.newBuilder().setUrlId(Urls.id(uri)).setUrl(uri.toString());
                    if (entry.modifiedAt() != null) {
                        url.setModifiedAt(Times.toProto(entry.modifiedAt()));
                    }
                    return url.build();
                }).stream()).distinct().toList();
    }

    private PageFetcher.Result fetch(CrawlOrder order, Request request) throws InterruptedException, FeedException {
        try {
            return site.fetch(order.getSourceId(), Duration.ofMillis(order.getMinDelayMs()), request);
        } catch (ForbiddenException e) {
            throw new FeedException("robots.txt excludes the feed");
        }
    }

    // ---------- articles ----------

    private CrawlEvent.Builder crawl(CrawlOrder order, UrlRef url) throws InterruptedException {
        try {
            PageFetcher.Result result = site.fetch(order.getSourceId(), Duration.ofMillis(order.getMinDelayMs()),
                    Request.of(url.getUrl(), order.getAllowedDomainsList()));
            return switch (result) {
                case Failure failure -> failed(url, failure);
                case NotModified _ -> failed(url, new Failure(304, "Unexpected HTTP 304", true, null));
                case Page page -> save(order, url, page);
            };
        } catch (ForbiddenException e) {
            return skipped(url, "robots.txt");
        } catch (IOException e) {
            LOG.warn("Could not save {}", url.getUrl(), e);
            return failed(url, new Failure(200, e.toString(), true, null));
        }
    }

    private CrawlEvent.Builder save(CrawlOrder order, UrlRef url, Page page) throws IOException, InterruptedException {
        Instant now = clock.instant();
        // Kept even if parsing fails, so a better parser can use it later without another download.
        String rawKey = "raw/%s/%s/%s-%d.html.gz".formatted(order.getSourceId(),
                DAY.format(LocalDate.ofInstant(now, ZoneOffset.UTC)), url.getUrlId(), now.toEpochMilli());
        store.put(rawKey, gzip(page.body()));

        Optional<ParsedArticle> parsed = parser.parse(page.finalUri(), page.contentType(), page.body());
        if (parsed.isEmpty()) {
            return skipped(url, "Not an article");
        }
        ParsedArticle content = parsed.get();
        if (content.language() != null && !content.language().toLowerCase(Locale.ROOT).startsWith("en")) {
            return skipped(url, "Language " + content.language());
        }

        Article article = article(order, page, content, rawKey, now);
        String articleKey = "parsed/" + article.getDocId() + ".pb";
        store.put(articleKey, article.toByteArray());
        // Before reporting success: if the crawler stops in between, the page is simply crawled again.
        send(Topic.INDEXING_ORDERS, article.getDocId(), IndexingOrder.newBuilder().setDocId(article.getDocId())
                .setArticleKey(articleKey).setCrawledAt(article.getCrawledAt()).build());
        LOG.info("Fetched {}", article.getUrl());
        return CrawlEvent.newBuilder().setUrlFetched(UrlFetched.newBuilder().setUrlId(url.getUrlId())
                .setDocId(article.getDocId()).setContentHash(article.getContentHash()).setHttpStatus(200));
    }

    private static Article article(CrawlOrder order, Page page, ParsedArticle content, String rawKey, Instant now) {
        URI address = content.canonicalUri() != null && Urls.isOn(content.canonicalUri(), order.getAllowedDomainsList())
                ? content.canonicalUri()
                : Urls.normalize(page.finalUri().toString()).orElse(page.finalUri());
        boolean estimated = content.publishedAt() == null || content.publishedAt().isAfter(now);
        String text = (content.title() + "\n" + content.body()).toLowerCase(Locale.ROOT).replaceAll("\\s+", " ");
        return Article.newBuilder()
                .setDocId(Urls.id(address))
                .setUrl(address.toString())
                .setSourceId(order.getSourceId())
                .setTitle(content.title())
                .setBody(content.body())
                .setAuthor(content.author() == null ? "" : content.author())
                .setLanguage(content.language() == null ? "" : content.language())
                .setPublishedAt(Times.toProto(estimated ? now : content.publishedAt()))
                .setPublishedAtEstimated(estimated)
                .setCrawledAt(Times.toProto(now))
                .setContentHash(Urls.sha256(text))
                .setRawKey(rawKey)
                .build();
    }

    private static CrawlEvent.Builder failed(UrlRef url, Failure failure) {
        UrlFailed.Builder event = UrlFailed.newBuilder().setUrlId(url.getUrlId()).setHttpStatus(failure.httpStatus())
                .setError(failure.error()).setRetryable(failure.retryable());
        if (failure.retryAfter() != null) {
            event.setRetryAfterS((int) Math.min(failure.retryAfter().toSeconds(), 86_400));
        }
        return CrawlEvent.newBuilder().setUrlFailed(event);
    }

    private static CrawlEvent.Builder skipped(UrlRef url, String reason) {
        return CrawlEvent.newBuilder().setUrlSkipped(UrlSkipped.newBuilder().setUrlId(url.getUrlId()).setReason(reason));
    }

    // ---------- messages ----------

    private void report(CrawlOrder order, CrawlEvent.Builder event) throws IOException, InterruptedException {
        send(Topic.CRAWL_EVENTS, order.getJobId(), event.setEventId(UUID.randomUUID().toString())
                .setOrderId(order.getOrderId()).setAttempt(order.getAttempt()).setJobId(order.getJobId())
                .setCrawlerId(crawlerId).setOccurredAt(Times.toProto(clock.instant())).build());
    }

    private <T extends MessageLite> void send(Topic<T> topic, String key, T message) throws IOException, InterruptedException {
        try {
            publisher.publish(topic, key, message).get(60, TimeUnit.SECONDS);
        } catch (ExecutionException | TimeoutException e) {
            throw new IOException("Could not publish to " + topic.name(), e);
        }
    }

    private static byte[] gzip(byte[] content) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(bytes)) {
            gzip.write(content);
        }
        return bytes.toByteArray();
    }

    private static String emptyToNull(String text) {
        return text.isEmpty() ? null : text;
    }
}
