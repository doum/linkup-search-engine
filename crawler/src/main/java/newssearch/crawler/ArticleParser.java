package newssearch.crawler;

import java.net.URI;
import java.time.Instant;
import java.util.Optional;

/** Extracts the article from a page. */
@FunctionalInterface
public interface ArticleParser {

    /** Empty when the page is not an article. */
    Optional<ParsedArticle> parse(URI uri, String contentType, byte[] html);

    /** @param canonicalUri, author, language and publishedAt are null when the page doesn't state them */
    record ParsedArticle(
            URI canonicalUri, String title, String body, String author, String language, Instant publishedAt) {}
}
