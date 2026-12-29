package newssearch.search;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import newssearch.common.ManualTime;
import newssearch.common.Times;
import newssearch.indexer.LuceneArticleIndex;
import newssearch.proto.v1.Article;
import newssearch.search.ArticleSearcher.Hit;
import newssearch.search.ArticleSearcher.IndexUnavailableException;
import newssearch.search.ArticleSearcher.Query;
import newssearch.search.ArticleSearcher.Results;
import newssearch.search.ArticleSearcher.Sort;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Searches an index written by the real indexer code. */
class LuceneArticleSearcherTest {

    private static final Instant NOW = Instant.parse("2026-12-29T10:00:00Z");

    @TempDir Path folder;
    private LuceneArticleIndex index;
    private LuceneArticleSearcher searcher;

    @BeforeEach
    void open() throws Exception {
        index = new LuceneArticleIndex(folder, "k1");
        searcher = new LuceneArticleSearcher(folder, LuceneArticleSearcher.Ranking.DEFAULT, new ManualTime(NOW));
    }

    @AfterEach
    void close() throws Exception {
        searcher.close();
        index.close();
    }

    private void add(String id, String source, Duration age, String title, String body) throws Exception {
        index.upsert(Article.newBuilder().setDocId(id).setUrl("https://news.example/" + id).setSourceId(source)
                .setTitle(title).setBody(body).setPublishedAt(Times.toProto(NOW.minus(age))).setContentHash(id).build());
    }

    private void publish() throws Exception {
        index.commit(Map.of());
        searcher.refresh();
    }

    private Results search(String text) throws Exception {
        return searcher.search(new Query(text, null, null, null, Sort.RELEVANCE, 0, 10));
    }

    private static List<String> ids(Results results) {
        return results.hits().stream().map(Hit::id).toList();
    }

    @Test
    void isUnavailableUntilTheFirstCommit() throws Exception {
        assertThatThrownBy(() -> search("x")).isInstanceOf(IndexUnavailableException.class);
        add("a", "s", Duration.ZERO, "Climate", "Text");
        publish();
        assertThat(ids(search("climate"))).containsExactly("a");
    }

    @Test
    void returnsWhatTheIndexerStored() throws Exception {
        add("a", "s", Duration.ofHours(1), "Elections in Ghana", "The voters  waited.\nLong lines.");
        publish();

        Hit hit = search("voter election").hits().getFirst(); // other word forms
        assertThat(hit).isEqualTo(new Hit("a", "Elections in Ghana", "https://news.example/a", "s",
                NOW.minus(Duration.ofHours(1)), "The voters waited. Long lines.", hit.score()));
    }

    @Test
    void newerArticlesWinWhenOtherwiseEqual() throws Exception {
        add("old", "s", Duration.ofDays(30), "Climate summit", "Same words");
        add("new", "s", Duration.ofDays(1), "Climate summit", "Same words");
        publish();

        Results results = search("climate");
        assertThat(ids(results)).containsExactly("new", "old");
        // 1 + 2^(-1/3) against 1 + 2^(-10)
        assertThat((double) results.hits().get(0).score() / results.hits().get(1).score())
                .isCloseTo((1 + Math.pow(2, -1 / 3.0)) / (1 + Math.pow(2, -10)), org.assertj.core.data.Offset.offset(0.001));
    }

    @Test
    void titleMatchesCountMore() throws Exception {
        add("body", "s", Duration.ofDays(1), "Other news today", "climate policy");
        add("title", "s", Duration.ofDays(1), "Climate policy today", "other news");
        publish();

        assertThat(ids(search("climate"))).containsExactly("title", "body");
    }

    @Test
    void needsAllTermsButFallsBackToAny() throws Exception {
        add("both", "s", Duration.ofDays(9), "Climate summit", "Text");
        add("one", "s", Duration.ZERO, "Climate", "Text");
        publish();

        assertThat(ids(search("climate summit"))).containsExactly("both");
        assertThat(ids(search("climate zebra"))).containsExactlyInAnyOrder("one", "both");
        assertThat(search("zebra").total()).isZero();
    }

    @Test
    void filtersSortsAndPages() throws Exception {
        add("a", "s1", Duration.ofDays(1), "Climate", "Text");
        add("b", "s1", Duration.ofDays(2), "Climate climate", "Climate");
        add("c", "s2", Duration.ofDays(3), "Climate", "Text");
        publish();

        assertThat(ids(searcher.search(new Query("climate", "s2", null, null, Sort.RELEVANCE, 0, 10)))).containsExactly("c");
        assertThat(ids(searcher.search(new Query("climate", null, NOW.minus(Duration.ofDays(2)), NOW.minus(Duration.ofDays(1)),
                Sort.RELEVANCE, 0, 10)))).containsExactly("b"); // from is included, to is not
        Results page = searcher.search(new Query("climate", null, null, null, Sort.DATE, 1, 1));
        assertThat(ids(page)).containsExactly("b");
        assertThat(page.total()).isEqualTo(3);
        assertThat(page.hits().getFirst().score()).isPositive();
        assertThat(searcher.search(new Query("climate", null, null, null, Sort.DATE, 50, 10)).hits()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"the", "\"", "((", "+ | -", "-climate", "*", "a~2", "\\", "climate AND", "日本"})
    void acceptsAnyInput(String text) throws Exception {
        add("a", "s", Duration.ZERO, "Climate", "Text");
        publish();
        assertThat(search(text)).isNotNull();
    }
}
