package newssearch.crawler;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import mockwebserver3.MockResponse;
import mockwebserver3.MockWebServer;
import mockwebserver3.RecordedRequest;
import newssearch.crawler.PageFetcher.Failure;
import newssearch.crawler.PageFetcher.NotModified;
import newssearch.crawler.PageFetcher.Page;
import newssearch.crawler.PageFetcher.Request;
import newssearch.crawler.PageFetcher.Result;
import okhttp3.Dns;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class OkHttpPageFetcherTest {

    private final MockWebServer server = new MockWebServer();
    private final PageFetcher fetcher = new OkHttpPageFetcher("test-bot/1", Clock.systemUTC(), Dns.SYSTEM,
            Duration.ofSeconds(1), Duration.ofMillis(300), Duration.ofSeconds(2));

    @BeforeEach
    void start() throws Exception {
        server.start();
    }

    @AfterEach
    void stop() {
        server.close();
    }

    private Result fetch(String path) throws InterruptedException {
        return fetcher.fetch(new Request(server.url(path).uri(), "\"v1\"", null, List.of(server.getHostName())));
    }

    private static MockResponse.Builder response(int status) {
        return new MockResponse.Builder().code(status);
    }

    @Test
    void downloadsAPage() throws Exception {
        server.enqueue(response(200).addHeader("Content-Type", "text/html").addHeader("ETag", "\"v2\"").body("hello").build());

        Page page = (Page) fetch("/a");

        assertThat(page.body()).asString().isEqualTo("hello");
        assertThat(page.etag()).isEqualTo("\"v2\"");
        RecordedRequest request = server.takeRequest(1, TimeUnit.SECONDS);
        assertThat(request.getHeaders().get("User-Agent")).isEqualTo("test-bot/1");
        assertThat(request.getHeaders().get("If-None-Match")).isEqualTo("\"v1\"");
    }

    @Test
    void tellsTemporaryFromPermanentFailures() throws Exception {
        server.enqueue(response(304).build());
        server.enqueue(response(404).build());
        server.enqueue(response(503).addHeader("Retry-After", "120").build());

        assertThat(fetch("/a")).isInstanceOf(NotModified.class);
        assertThat(fetch("/a")).isEqualTo(new Failure(404, "HTTP 404", false, null));
        assertThat(fetch("/a")).isEqualTo(new Failure(503, "HTTP 503", true, Duration.ofSeconds(120)));
    }

    @Test
    void givesUpOnSilentServers() throws Exception {
        server.enqueue(response(200).body("late").headersDelay(5, TimeUnit.SECONDS).build());

        assertThat(fetch("/a")).isInstanceOfSatisfying(Failure.class, failure -> assertThat(failure.retryable()).isTrue());
    }

    @Test
    void followsRedirectsOnlyWithinTheAllowedDomains() throws Exception {
        server.enqueue(response(301).addHeader("Location", "/b").build());
        server.enqueue(response(200).body("moved").build());
        assertThat(((Page) fetch("/a")).finalUri().getPath()).isEqualTo("/b");

        server.enqueue(response(302).addHeader("Location", "http://169.254.169.254/secrets").build());
        assertThat(fetch("/a")).isInstanceOfSatisfying(Failure.class,
                failure -> assertThat(failure.error()).contains("Outside the allowed domains"));
        assertThat(server.getRequestCount()).isEqualTo(3);

        for (int i = 0; i < 6; i++) {
            server.enqueue(response(302).addHeader("Location", "/loop").build());
        }
        assertThat(fetch("/loop")).isInstanceOfSatisfying(Failure.class,
                failure -> assertThat(failure.error()).isEqualTo("Too many redirects"));
    }

    @Test
    void refusesHugePages() throws Exception {
        server.enqueue(response(200).body("x".repeat(5 * 1024 * 1024 + 1)).build());

        assertThat(fetch("/a")).isInstanceOfSatisfying(Failure.class, failure -> assertThat(failure.error()).startsWith("Larger"));
    }

    @Test
    void refusesNamesInTheLocalNetwork() throws Exception {
        PageFetcher real = new OkHttpPageFetcher("test-bot/1", Clock.systemUTC());

        Result result = real.fetch(new Request(URI.create("http://localhost:" + server.getPort() + "/"), null, null, List.of("localhost")));

        assertThat(result).isInstanceOfSatisfying(Failure.class, failure -> assertThat(failure.error()).contains("not a public address"));
        assertThat(server.getRequestCount()).isZero();
    }
}
