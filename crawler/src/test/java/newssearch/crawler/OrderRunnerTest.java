package newssearch.crawler;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import newssearch.common.InMemoryObjectStore;
import newssearch.common.ManualTime;
import newssearch.common.RecordingPublisher;
import newssearch.common.Sleeper;
import newssearch.common.Topic;
import newssearch.common.Urls;
import newssearch.crawler.PageFetcher.Failure;
import newssearch.crawler.PageFetcher.NotModified;
import newssearch.proto.v1.Article;
import newssearch.proto.v1.CrawlEvent;
import newssearch.proto.v1.CrawlEvent.EventCase;
import newssearch.proto.v1.CrawlOrder;
import newssearch.proto.v1.DiscoverWork;
import newssearch.proto.v1.Feed;
import newssearch.proto.v1.FetchWork;
import newssearch.proto.v1.IndexingOrder;
import newssearch.proto.v1.UrlRef;
import org.junit.jupiter.api.Test;

/** A whole order against a pretend web, with the time under control. */
class OrderRunnerTest {

    private static final String SITE = "https://news.example";
    private static final Instant START = Instant.parse("2026-12-29T10:00:00Z");

    private final ManualTime time = new ManualTime(START);
    private final FakePageFetcher web = new FakePageFetcher(time);
    private final InMemoryObjectStore store = new InMemoryObjectStore();
    private final RecordingPublisher publisher = new RecordingPublisher();

    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private int steps;

    private void run(CrawlOrder.Builder order) {
        run(order, time);
    }

    private void run(CrawlOrder.Builder order, Sleeper sleeper) {
        SiteAccess site = new SiteAccess(web, "test-bot", time, sleeper, metrics);
        new OrderRunner(site, new JsoupArticleParser(), store, publisher, time, "c1", metrics).run(order.setOrderId("o1").setAttempt(1)
                .setJobId("j1").setSourceId("news").setMinDelayMs(1000).addAllowedDomains("news.example").build(), () -> steps++);
    }

    private static CrawlOrder.Builder fetch(String... paths) {
        FetchWork.Builder work = FetchWork.newBuilder();
        for (String path : paths) {
            work.addUrls(UrlRef.newBuilder().setUrlId(path).setUrl(SITE + path));
        }
        return CrawlOrder.newBuilder().setFetch(work);
    }

    private static CrawlOrder.Builder discover() {
        return CrawlOrder.newBuilder().setDiscover(DiscoverWork.newBuilder().addFeeds(
                Feed.newBuilder().setUrl(SITE + "/feed").setKind(Feed.Kind.KIND_RSS).setEtag("old")));
    }

    private static String page(String head, String body) {
        return "<html lang='en'><head><meta property='og:type' content='article'><meta property='og:title' content='Title'>"
                + head + "</head><body><div>" + ("<p>" + body + "</p>").repeat(20) + "</div></body></html>";
    }

    private List<CrawlEvent> events() {
        return publisher.sent().stream().filter(sent -> sent.topic() == Topic.CRAWL_EVENTS)
                .map(sent -> (CrawlEvent) sent.message()).toList();
    }

    @Test
    void storesAndAnnouncesArticles() throws Exception {
        web.page(SITE + "/a", page("<link rel='canonical' href='/a-canonical?utm_source=x'>"
                + "<meta property='article:published_time' content='2026-12-28T08:00:00+0000'>", "Some news text."));

        run(fetch("/a"));

        assertThat(publisher.sent()).extracting(sent -> sent.topic().name())
                .containsExactly("indexing_orders", "crawl_events", "crawl_events"); // indexing before success
        IndexingOrder indexing = (IndexingOrder) publisher.sent().getFirst().message();
        Article article = Article.parseFrom(store.get(indexing.getArticleKey()).orElseThrow());
        assertThat(article.getUrl()).isEqualTo(SITE + "/a-canonical");
        assertThat(article.getDocId()).isEqualTo(Urls.sha256(SITE + "/a-canonical")).isEqualTo(indexing.getDocId());
        assertThat(article.getPublishedAt().getSeconds()).isEqualTo(Instant.parse("2026-12-28T08:00:00Z").getEpochSecond());
        assertThat(article.getPublishedAtEstimated()).isFalse();
        assertThat(store.get(article.getRawKey())).isPresent();
        assertThat(article.getRawKey()).startsWith("raw/news/2026/12/29/");
        assertThat(events()).extracting(CrawlEvent::getEventCase).containsExactly(EventCase.URL_FETCHED, EventCase.COMPLETED);
    }

    @Test
    void replacesMissingAndFutureDates() throws Exception {
        web.page(SITE + "/a", page("<meta property='article:published_time' content='2030-01-01'>", "Some news text."));

        run(fetch("/a"));

        Article article = Article.parseFrom(store.get(store.list("parsed/", "", 1).getFirst()).orElseThrow());
        assertThat(article.getPublishedAtEstimated()).isTrue();
        assertThat(article.getPublishedAt()).isEqualTo(article.getCrawledAt());
    }

    @Test
    void followsRobotsTxtAndItsDelay() {
        web.page(SITE + "/robots.txt", "User-agent: *\nDisallow: /private\nCrawl-delay: 10\n");
        web.page(SITE + "/a", page("", "Some news text.")).page(SITE + "/b", page("", "Other news text."));

        run(fetch("/a", "/private/x", "/b"));

        assertThat(events()).extracting(CrawlEvent::getEventCase).containsExactly(
                EventCase.URL_FETCHED, EventCase.URL_SKIPPED, EventCase.URL_FETCHED, EventCase.COMPLETED);
        assertThat(web.requests()).extracting(request -> request.uri().getPath()).containsExactly("/robots.txt", "/a", "/b");
        assertThat(time.instant()).isEqualTo(START.plusSeconds(20));
    }

    @Test
    void postponesWhileRobotsTxtIsBroken() {
        web.respond(SITE + "/robots.txt", Duration.ZERO, new Failure(500, "HTTP 500", true, null));

        run(fetch("/a"));

        assertThat(events().getFirst().getUrlFailed().getRetryable()).isTrue();
        assertThat(web.requests()).hasSize(1);
    }

    @Test
    void reportsFailuresAndContinues() {
        web.respond(SITE + "/slow", Duration.ofSeconds(60), new Failure(0, "timeout", true, null));
        web.respond(SITE + "/busy", Duration.ZERO, new Failure(429, "HTTP 429", true, Duration.ofMinutes(2)));
        web.page(SITE + "/list", "<html><body><p>Just a list</p></body></html>");
        web.page(SITE + "/fr", page("", "Encore du texte en fran&ccedil;ais.").replace("lang='en'", "lang='fr'"));

        run(fetch("/slow", "/busy", "/missing", "/list", "/fr"));

        List<CrawlEvent> events = events();
        assertThat(events.get(0).getUrlFailed().getRetryable()).isTrue();
        assertThat(events.get(1).getUrlFailed().getRetryAfterS()).isEqualTo(120);
        assertThat(events.get(2).getUrlFailed().getHttpStatus()).isEqualTo(404);
        assertThat(events.get(2).getUrlFailed().getRetryable()).isFalse();
        assertThat(events.get(3).getUrlSkipped().getReason()).isEqualTo("Not an article");
        assertThat(events.get(4).getUrlSkipped().getReason()).isEqualTo("Language fr");
        assertThat(events.get(5).getEventCase()).isEqualTo(EventCase.COMPLETED);
        assertThat(store.list("raw/", "", 10)).hasSize(2); // kept for a better parser
        assertThat(steps).isEqualTo(5); // a failure is progress too
        assertThat(metrics.get("crawler.pages").tags("source", "news", "result", "failed").counter().count()).isEqualTo(3);
        assertThat(metrics.get("crawler.pages").tags("source", "news", "result", "skipped").counter().count()).isEqualTo(2);
        assertThat(metrics.get("crawler.request").tag("outcome", "no_response").timer().totalTime(TimeUnit.SECONDS)).isEqualTo(60);
    }

    @Test
    void discoversOnlyLinksOnTheSite() {
        web.respond(SITE + "/feed", Duration.ZERO, new PageFetcher.Page(null, "application/rss+xml", """
                <?xml version="1.0"?><rss version="2.0"><channel><link>https://news.example</link>
                <item><link>https://news.example/a?utm_source=rss</link><pubDate>Mon, 28 Dec 2026 08:00:00 +0000</pubDate></item>
                <item><link>https://news.example/a</link><pubDate>Mon, 28 Dec 2026 08:00:00 GMT</pubDate></item>
                <item><link>https://elsewhere.example/b</link></item></channel></rss>
                """.getBytes(StandardCharsets.UTF_8), "new", null));

        run(discover());

        assertThat(web.requests().getLast().etag()).isEqualTo("old");
        assertThat(events().getFirst().getDiscovered().getFeed().getEtag()).isEqualTo("new");
        assertThat(events().getFirst().getDiscovered().getUrlsList()).singleElement()
                .extracting(UrlRef::getUrl).isEqualTo(SITE + "/a");
    }

    @Test
    void aLongFeedGetsItsNewEtagOnlyWithTheLastLinks() {
        String items = IntStream.range(0, 501).mapToObj(i -> "<item><link>" + SITE + "/" + i + "</link></item>")
                .collect(Collectors.joining());
        web.respond(SITE + "/feed", Duration.ZERO, new PageFetcher.Page(null, "application/rss+xml",
                ("<rss version='2.0'><channel>" + items + "</channel></rss>").getBytes(StandardCharsets.UTF_8), "new", null));

        run(discover());

        assertThat(events()).filteredOn(CrawlEvent::hasDiscovered).extracting(event -> event.getDiscovered().getUrlsCount())
                .containsExactly(500, 1);
        assertThat(events()).filteredOn(CrawlEvent::hasDiscovered).extracting(event -> event.getDiscovered().getFeed().getEtag())
                .containsExactly("old", "new");
    }

    @Test
    void unchangedFeedKeepsItsEtag() {
        web.respond(SITE + "/feed", Duration.ZERO, new NotModified());

        run(discover());

        assertThat(events().getFirst().getDiscovered().getFeed().getEtag()).isEqualTo("old");
        assertThat(events().getLast().getEventCase()).isEqualTo(EventCase.COMPLETED);
    }

    @Test
    void failsWhenNoFeedCanBeRead() {
        web.page(SITE + "/feed", "<html>Maintenance</html>");

        run(discover());

        assertThat(events()).singleElement().extracting(event -> event.getFailed().getError()).asString().contains("Not an RSS");
    }

    @Test
    void reportsWhenItIsStopped() {
        web.page(SITE + "/a", page("", "Some news text."));

        run(fetch("/a"), duration -> {
            throw new InterruptedException();
        });

        assertThat(events()).singleElement().extracting(event -> event.getFailed().getError()).asString().contains("stopped");
    }
}
