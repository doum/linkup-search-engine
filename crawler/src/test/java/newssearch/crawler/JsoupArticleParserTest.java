package newssearch.crawler;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;
import newssearch.crawler.ArticleParser.ParsedArticle;
import org.junit.jupiter.api.Test;

class JsoupArticleParserTest {

    private static final String TEXT = "<p>" + "A sentence of the story. ".repeat(10) + "</p>";

    private static Optional<ParsedArticle> parse(String html) {
        return new JsoupArticleParser().parse(URI.create("https://news.example/a"), "text/html", html.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void prefersStructuredData() {
        ParsedArticle article = parse("""
                <html lang="en-GB"><head><title>Title | Site</title><script type="application/ld+json">
                {"@graph":[{"@type":"WebPage"},{"@type":"NewsArticle","headline":"Real &amp; true","datePublished":"2026-12-28T10:00:00+01:00",
                "author":[{"name":"Ann"}]}]}</script></head><body><div>%s</div></body></html>""".formatted(TEXT)).orElseThrow();

        assertThat(article.title()).isEqualTo("Real & true");
        assertThat(article.author()).isEqualTo("Ann");
        assertThat(article.publishedAt()).isEqualTo(Instant.parse("2026-12-28T09:00:00Z"));
        assertThat(article.language()).isEqualTo("en-GB");
    }

    /** Some sites use the article element for teasers of other stories, and a plain div for the story itself. */
    @Test
    void findsTheStoryBetweenTeasers() {
        ParsedArticle article = parse("""
                <html><head><meta property="og:type" content="article"><meta property="og:title" content="Title"></head><body>
                <nav><p>Menu</p></nav><article><p>Teaser one</p></article><div class="entry">%s<h2>Part two</h2>%s
                <div class="wp-caption"><p class="wp-caption-text">Photo credit</p></div><script>ignored()</script></div><article><p>Teaser two</p></article><footer><p>Legal</p></footer></body></html>"""
                .formatted(TEXT, TEXT)).orElseThrow();

        assertThat(article.body()).startsWith("A sentence").contains("Part two").doesNotContain("Teaser", "Menu", "Legal", "ignored", "Photo");
    }

    @Test
    void rejectsOtherPages() {
        assertThat(parse("<html><head><title>Home</title></head><body>" + TEXT + "</body></html>")).isEmpty();
        assertThat(parse("<html><head><meta property='og:type' content='article'><title>Video</title></head><body><p>Short</p></body></html>")).isEmpty();
        assertThat(parse("")).isEmpty();
    }
}
