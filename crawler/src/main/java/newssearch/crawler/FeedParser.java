package newssearch.crawler;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.jsoup.parser.Parser;

/** Reads the links from RSS and Atom feeds. */
final class FeedParser {

    /** @param modifiedAt null if the feed doesn't say */
    record Entry(String url, Instant modifiedAt) {}

    private FeedParser() {}

    /** Fails if it is not a feed at all, for example an error page. */
    static List<Entry> parse(byte[] content) throws IOException {
        Document document = Jsoup.parse(new ByteArrayInputStream(content), null, "", Parser.xmlParser());
        if (document.selectFirst("rss, feed, rdf|RDF") == null) {
            throw new IOException("Not an RSS or Atom feed");
        }
        List<Entry> entries = new ArrayList<>();
        for (Element item : document.select("item, entry")) {
            Element atomLink = item.selectFirst("> link[href][rel=alternate], > link[href]:not([rel])");
            String url = atomLink != null ? atomLink.attr("href") : text(item, "> link");
            Instant modifiedAt = null;
            for (String name : List.of("> updated", "> pubDate", "> published", "> dc|date")) {
                if (modifiedAt == null) {
                    modifiedAt = Dates.parse(text(item, name));
                }
            }
            if (!url.isBlank()) {
                entries.add(new Entry(url.strip(), modifiedAt));
            }
        }
        return entries;
    }

    private static String text(Element item, String selector) {
        Element found = item.selectFirst(selector);
        return found == null ? "" : found.text();
    }
}
