package newssearch.crawler;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class FeedParserTest {

    @Test
    void readsAtom() throws Exception {
        String feed = """
                <feed xmlns="http://www.w3.org/2005/Atom"><link href="https://news.example/"/><entry>
                <link rel="edit" href="https://news.example/edit"/><link rel="alternate" href="https://news.example/a?x=1&amp;y=2"/>
                <published>2026-12-27T00:00:00Z</published><updated>2026-12-28T00:00:00Z</updated></entry></feed>""";

        assertThat(FeedParser.parse(feed.getBytes(StandardCharsets.UTF_8))).containsExactly(
                new FeedParser.Entry("https://news.example/a?x=1&y=2", Instant.parse("2026-12-28T00:00:00Z")));
    }

    @Test
    void readsDates() {
        assertThat(Dates.parse("Tue, 29 Dec 2026 08:46:36 +0000")).isEqualTo("2026-12-29T08:46:36Z");
        assertThat(Dates.parse("2026-12-29T08:46:36+0100")).isEqualTo("2026-12-29T07:46:36Z");
        assertThat(Dates.parse("2026-12-29")).isEqualTo("2026-12-29T00:00:00Z");
        assertThat(Dates.parse("yesterday")).isNull();
        assertThat(Dates.parse("")).isNull();
    }
}
