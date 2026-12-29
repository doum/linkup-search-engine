package newssearch.index;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.en.EnglishAnalyzer;

/** What the indexer writes and search reads. Changing it means rebuilding the index. */
public final class IndexSchema {

    public static final String ID = "id";
    public static final String TITLE = "title";
    public static final String BODY = "body";
    public static final String SNIPPET = "snippet";
    public static final String URL = "url";
    public static final String SOURCE = "source";
    /** Epoch milliseconds. */
    public static final String PUBLISHED_AT = "published_at";
    public static final String CONTENT_HASH = "content_hash";

    private IndexSchema() {}

    /** Must be the same for writing and searching. */
    public static Analyzer analyzer() {
        return new EnglishAnalyzer();
    }
}
