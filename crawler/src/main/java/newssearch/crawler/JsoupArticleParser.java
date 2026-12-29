package newssearch.crawler;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.Charset;
import java.nio.charset.IllegalCharsetNameException;
import java.nio.charset.UnsupportedCharsetException;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import newssearch.common.Urls;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;

/** Prefers what the page states about itself (JSON-LD, then OpenGraph), and finds the text by its shape. */
public final class JsoupArticleParser implements ArticleParser {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Pattern CHARSET = Pattern.compile("charset=\"?([^;\"\\s]+)", Pattern.CASE_INSENSITIVE);
    private static final int MIN_BODY_LENGTH = 200;

    @Override
    public Optional<ParsedArticle> parse(URI uri, String contentType, byte[] html) {
        Document page;
        try {
            page = Jsoup.parse(new ByteArrayInputStream(html), charset(contentType), uri.toString());
        } catch (IOException e) {
            return Optional.empty();
        }
        JsonNode data = structuredData(page);
        if (data == null && !meta(page, "og:type").equals("article")) {
            return Optional.empty();
        }
        String title = first(text(data, "headline"), meta(page, "og:title"), page.select("h1").text(), page.title());
        String language = page.select("html").attr("lang");
        URI canonical = Urls.normalize(page.select("link[rel=canonical]").attr("abs:href")).orElse(null);
        Instant publishedAt = Dates.parse(first(text(data, "datePublished"), meta(page, "article:published_time")));
        String author = first(author(data), meta(page, "author"));
        String body = first(text(data, "articleBody"), body(page));
        if (title.isEmpty() || body.length() < MIN_BODY_LENGTH) {
            return Optional.empty();
        }
        return Optional.of(new ParsedArticle(canonical, title, body, emptyToNull(author), emptyToNull(language), publishedAt));
    }

    private static String charset(String contentType) {
        Matcher matcher = CHARSET.matcher(contentType);
        try {
            return matcher.find() ? Charset.forName(matcher.group(1)).name() : null; // null: jsoup looks in the page
        } catch (IllegalCharsetNameException | UnsupportedCharsetException e) {
            return null;
        }
    }

    /** The element whose own paragraphs hold the most text. Removes the rest of the page as it goes. */
    private static String body(Document page) {
        page.select("script, style, noscript, nav, aside, footer, form, figure, iframe, [class*=caption], [hidden]").remove();
        Map<Element, Integer> lengths = new HashMap<>();
        for (Element paragraph : page.select("p")) {
            if (paragraph.parent() != null) {
                lengths.merge(paragraph.parent(), paragraph.text().length(), Integer::sum);
            }
        }
        return lengths.entrySet().stream().max(Map.Entry.comparingByValue())
                .map(entry -> entry.getKey().select("p, h2, h3, h4, li, blockquote:not(:has(p))").stream()
                        .map(Element::text).filter(text -> !text.isBlank()).collect(Collectors.joining("\n")))
                .orElse("");
    }

    /** The JSON-LD description of the article, or null. */
    private static JsonNode structuredData(Document page) {
        for (Element script : page.select("script[type=application/ld+json]")) {
            try {
                JsonNode article = findArticle(JSON.readTree(script.data()));
                if (article != null) {
                    return article;
                }
            } catch (JsonProcessingException e) {
                // Broken data is common. OpenGraph is used instead.
            }
        }
        return null;
    }

    private static JsonNode findArticle(JsonNode node) {
        if (node.isArray()) {
            for (JsonNode item : node) {
                JsonNode found = findArticle(item);
                if (found != null) {
                    return found;
                }
            }
            return null;
        }
        JsonNode type = node.path("@type");
        String name = type.isArray() ? type.path(0).asText() : type.asText();
        if (name.endsWith("Article") || name.equals("BlogPosting")) {
            return node;
        }
        return node.has("@graph") ? findArticle(node.get("@graph")) : null;
    }

    private static String author(JsonNode data) {
        if (data == null) {
            return "";
        }
        JsonNode author = data.path("author");
        JsonNode one = author.isArray() ? author.path(0) : author;
        return one.isTextual() ? one.asText() : one.path("name").asText("");
    }

    private static String text(JsonNode data, String field) {
        // Values sometimes contain HTML entities or tags.
        return data == null ? "" : Jsoup.parse(data.path(field).asText("")).text();
    }

    private static String meta(Document page, String name) {
        Element meta = page.selectFirst("meta[property=" + name + "], meta[name=" + name + "]");
        return meta == null ? "" : meta.attr("content").strip();
    }

    private static String first(String... values) {
        for (String value : values) {
            if (!value.isBlank()) {
                return value.strip();
            }
        }
        return "";
    }

    private static String emptyToNull(String text) {
        return text.isEmpty() ? null : text;
    }
}
