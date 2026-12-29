package newssearch.crawler;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import newssearch.common.ManualTime;
import org.junit.jupiter.api.Test;

class FakePageFetcherTest {

    private final ManualTime time = new ManualTime(Instant.EPOCH);
    private final FakePageFetcher web = new FakePageFetcher(time);

    @Test
    void slowSiteTakesManualTimeOnly() throws Exception {
        var timeout = new PageFetcher.Failure(0, "timeout", true, null);
        web.respond("https://slow.example/a", Duration.ofMinutes(16), timeout);

        assertThat(web.fetch(PageFetcher.Request.of("https://slow.example/a", List.of()))).isEqualTo(timeout);
        assertThat(time.instant()).isEqualTo(Instant.EPOCH.plus(Duration.ofMinutes(16)));
    }

    @Test
    void unknownPagesAreNotFound() throws Exception {
        web.page("https://news.example/a", "<html>");

        assertThat(web.fetch(PageFetcher.Request.of("https://news.example/a", List.of()))).isInstanceOf(PageFetcher.Page.class);
        assertThat(web.fetch(PageFetcher.Request.of("https://news.example/b", List.of())))
                .isInstanceOfSatisfying(PageFetcher.Failure.class, f -> assertThat(f.httpStatus()).isEqualTo(404));
        assertThat(web.requests()).hasSize(2);
    }
}
