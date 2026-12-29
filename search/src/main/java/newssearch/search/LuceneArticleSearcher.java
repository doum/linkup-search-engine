package newssearch.search;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import newssearch.index.IndexSchema;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.KeywordField;
import org.apache.lucene.document.LongField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.queries.function.FunctionScoreQuery;
import org.apache.lucene.queryparser.simple.SimpleQueryParser;
import org.apache.lucene.search.BooleanClause.Occur;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.SearcherManager;
import org.apache.lucene.search.SortedNumericSelector;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;

/** Reads the index that the indexer writes. Safe for many threads. */
public final class LuceneArticleSearcher implements ArticleSearcher, AutoCloseable {

    /** Prefix and fuzzy searches are left out: they are expensive, and this is a public API. */
    private static final int SYNTAX = SimpleQueryParser.AND_OPERATOR | SimpleQueryParser.OR_OPERATOR
            | SimpleQueryParser.NOT_OPERATOR | SimpleQueryParser.PHRASE_OPERATOR | SimpleQueryParser.PRECEDENCE_OPERATORS
            | SimpleQueryParser.ESCAPE_OPERATOR | SimpleQueryParser.WHITESPACE_OPERATOR;

    /** @param recencyWeight how much a brand-new article gains: 1 doubles its score */
    public record Ranking(float titleWeight, double recencyWeight, Duration halfLife) {
        public static final Ranking DEFAULT = new Ranking(3, 1, Duration.ofDays(3));
    }

    private final Directory directory;
    private final Ranking ranking;
    private final Clock clock;
    private final Analyzer analyzer = IndexSchema.analyzer();
    private volatile SearcherManager searchers;
    private volatile int documents;

    public LuceneArticleSearcher(Path folder, Ranking ranking, Clock clock) throws IOException {
        Files.createDirectories(folder);
        this.directory = FSDirectory.open(folder);
        this.ranking = ranking;
        this.clock = clock;
        refresh();
    }

    /** Makes the indexer's latest commit searchable. Called regularly, by one thread. */
    public void refresh() throws IOException {
        if (searchers != null) {
            searchers.maybeRefresh();
        } else if (DirectoryReader.indexExists(directory)) {
            searchers = new SearcherManager(directory, null);
        }
        if (searchers != null) {
            IndexSearcher searcher = searchers.acquire();
            try {
                documents = searcher.getIndexReader().numDocs();
            } finally {
                searchers.release(searcher);
            }
        }
    }

    /** How many articles can be found. */
    public int documents() {
        return documents;
    }

    @Override
    public Results search(Query query) throws IOException, IndexUnavailableException {
        SearcherManager manager = searchers;
        if (manager == null) {
            throw new IndexUnavailableException();
        }
        IndexSearcher searcher = manager.acquire();
        try {
            Results results = search(searcher, query, Occur.MUST);
            return results.total() > 0 ? results : search(searcher, query, Occur.SHOULD);
        } finally {
            manager.release(searcher);
        }
    }

    private Results search(IndexSearcher searcher, Query query, Occur operator) throws IOException {
        SimpleQueryParser parser = new SimpleQueryParser(analyzer,
                Map.of(IndexSchema.TITLE, ranking.titleWeight(), IndexSchema.BODY, 1f), SYNTAX);
        parser.setDefaultOperator(operator);
        org.apache.lucene.search.Query text = parser.parse(query.text());
        if (text == null) {
            return new Results(0, true, List.of()); // nothing but common words such as "the"
        }
        org.apache.lucene.search.Query ranked = filtered(FunctionScoreQuery.boostByValue(
                text, new RecencyBoost(ranking.recencyWeight(), ranking.halfLife(), clock.millis())), query);

        int end = query.offset() + query.size();
        TopDocs found = query.sort() == Sort.RELEVANCE ? searcher.search(ranked, end)
                : searcher.search(ranked, end, new org.apache.lucene.search.Sort(LongField.newSortField(
                        IndexSchema.PUBLISHED_AT, true, SortedNumericSelector.Type.MAX)), true);
        List<Hit> hits = new ArrayList<>();
        StoredFields stored = searcher.storedFields();
        for (int i = query.offset(); i < found.scoreDocs.length; i++) {
            hits.add(hit(stored.document(found.scoreDocs[i].doc), found.scoreDocs[i]));
        }
        return new Results(found.totalHits.value(), found.totalHits.relation() == TotalHits.Relation.EQUAL_TO, hits);
    }

    private static org.apache.lucene.search.Query filtered(org.apache.lucene.search.Query scored, Query query) {
        BooleanQuery.Builder all = new BooleanQuery.Builder().add(scored, Occur.MUST);
        if (query.source() != null) {
            all.add(KeywordField.newExactQuery(IndexSchema.SOURCE, query.source()), Occur.FILTER);
        }
        if (query.from() != null || query.to() != null) {
            all.add(LongField.newRangeQuery(IndexSchema.PUBLISHED_AT,
                    query.from() == null ? Long.MIN_VALUE : query.from().toEpochMilli(),
                    query.to() == null ? Long.MAX_VALUE : query.to().toEpochMilli() - 1), Occur.FILTER);
        }
        return all.build();
    }

    private static Hit hit(Document document, ScoreDoc found) {
        return new Hit(document.get(IndexSchema.ID), document.get(IndexSchema.TITLE), document.get(IndexSchema.URL),
                document.get(IndexSchema.SOURCE),
                Instant.ofEpochMilli(document.getField(IndexSchema.PUBLISHED_AT).numericValue().longValue()),
                document.get(IndexSchema.SNIPPET), found.score);
    }

    @Override
    public void close() throws IOException {
        try (directory; SearcherManager _ = searchers) {
            analyzer.close();
        }
    }
}
