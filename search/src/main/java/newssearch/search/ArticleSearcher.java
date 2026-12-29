package newssearch.search;

import java.io.IOException;
import java.time.Instant;
import java.util.List;

@FunctionalInterface
public interface ArticleSearcher {

    Results search(Query query) throws IOException, IndexUnavailableException;

    enum Sort { RELEVANCE, DATE }

    /** @param source null for all sources
     *  @param from inclusive, null for no limit
     *  @param to exclusive, null for no limit */
    record Query(String text, String source, Instant from, Instant to, Sort sort, int offset, int size) {}

    record Results(long total, boolean totalIsExact, List<Hit> hits) {}

    record Hit(String id, String title, String url, String source, Instant publishedAt, String snippet, float score) {}

    /** No index has been created yet. */
    final class IndexUnavailableException extends Exception {}
}
