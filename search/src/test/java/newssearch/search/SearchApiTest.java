package newssearch.search;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.List;
import newssearch.common.ApiServer;
import newssearch.search.ArticleSearcher.Hit;
import newssearch.search.ArticleSearcher.IndexUnavailableException;
import newssearch.search.ArticleSearcher.Query;
import newssearch.search.ArticleSearcher.Results;
import newssearch.search.ArticleSearcher.Sort;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The HTTP API on its own: no index, only a mocked searcher. */
class SearchApiTest {

    private final ArticleSearcher searcher = mock(ArticleSearcher.class);
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final ApiServer service = new ApiServer(ApiServer.LOCALHOST, 0, new SearchApi(searcher, metrics)::register);
    private final HttpClient client = HttpClient.newHttpClient();

    @AfterEach
    void stop() {
        client.close();
        service.close();
    }

    @Test
    void returnsResults() throws Exception {
        when(searcher.search(any())).thenReturn(new Results(42, false, List.of(new Hit(
                "id1", "Title", "https://news.example/a", "example", Instant.parse("2026-12-27T18:04:00Z"), "Text", 1.5f))));

        var response = get("q=climate");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains(
                "\"query\":\"climate\"", "\"total\":42", "\"total_is_exact\":false", "\"took_ms\":",
                "\"published_at\":\"2026-12-27T18:04:00Z\"", "\"score\":1.5");
    }

    @Test
    void usesDefaults() throws Exception {
        when(searcher.search(any())).thenReturn(new Results(0, true, List.of()));

        get("q=climate");

        verify(searcher).search(new Query("climate", null, null, null, Sort.RELEVANCE, 0, 10));
    }

    @Test
    void passesPagingFiltersAndSort() throws Exception {
        when(searcher.search(any())).thenReturn(new Results(0, true, List.of()));

        get("q=climate%20summit&page=3&size=20&source=example&from=2026-12-01&to=2026-12-31&sort=date");

        verify(searcher).search(new Query("climate summit", "example", Instant.parse("2026-12-01T00:00:00Z"),
                Instant.parse("2027-01-01T00:00:00Z"), Sort.DATE, 40, 20));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "", "q=", "q=%20", "q=a&size=0", "q=a&size=51", "q=a&page=x", "q=a&page=21&size=50", "q=a&sort=best",
        "q=a&from=yesterday", "q=a&from=2026-12-02&to=2026-12-01", "q=a&to=%2B999999999-12-31"
    })
    void rejectsInvalidParameters(String parameters) throws Exception {
        assertThat(get(parameters).statusCode()).isEqualTo(400);
        verifyNoInteractions(searcher);
    }

    @Test
    void rejectsTooLongQuery() throws Exception {
        assertThat(get("q=" + "a".repeat(257)).statusCode()).isEqualTo(400);
    }

    @Test
    void missingIndexIsUnavailable() throws Exception {
        when(searcher.search(any())).thenThrow(new IndexUnavailableException());

        assertThat(get("q=a").statusCode()).isEqualTo(503);
    }

    private long queries(String outcome) {
        return metrics.get("search.duration").tag("outcome", outcome).timer().count();
    }

    @Test
    void measuresQueriesAndScores() throws Exception {
        Hit good = new Hit("1", "T", "u", "s", Instant.EPOCH, "", 8f);
        Hit weak = new Hit("2", "T", "u", "s", Instant.EPOCH, "", 2f);
        when(searcher.search(any())).thenReturn(new Results(2, true, List.of(good, weak)));
        get("q=climate");
        get("q=climate&sort=date"); // its first result is the newest, not the best
        when(searcher.search(any())).thenReturn(new Results(0, true, List.of()));
        get("q=nothing");
        get("q=");
        when(searcher.search(any())).thenThrow(new java.io.IOException("disk"));
        get("q=climate");

        assertThat(queries("results")).isEqualTo(2);
        assertThat(queries("no_results")).isEqualTo(1);
        assertThat(queries("invalid")).isEqualTo(1);
        assertThat(queries("error")).isEqualTo(1);
        assertThat(metrics.get("search.top.score").summary().count()).isEqualTo(1);
        assertThat(metrics.get("search.top.score").summary().max()).isEqualTo(8);
        assertThat(metrics.get("search.result.score").summary().count()).isEqualTo(4);
    }

    private HttpResponse<String> get(String parameters) throws Exception {
        var uri = URI.create("http://127.0.0.1:" + service.port() + "/api/v1/search?" + parameters);
        return client.send(HttpRequest.newBuilder(uri).build(), HttpResponse.BodyHandlers.ofString());
    }
}
