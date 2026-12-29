package newssearch.search;

import java.io.IOException;
import java.time.Duration;
import newssearch.index.IndexSchema;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.search.DoubleValues;
import org.apache.lucene.search.DoubleValuesSource;
import org.apache.lucene.search.IndexSearcher;

/** 1 + weight for an article published right now; the extra halves with every half-life. */
final class RecencyBoost extends DoubleValuesSource {

    private record Settings(double weight, long halfLifeMillis, long nowMillis) {}

    private final Settings settings;

    RecencyBoost(double weight, Duration halfLife, long nowMillis) {
        this.settings = new Settings(weight, halfLife.toMillis(), nowMillis);
    }

    @Override
    public DoubleValues getValues(LeafReaderContext context, DoubleValues scores) throws IOException {
        SortedNumericDocValues published = DocValues.getSortedNumeric(context.reader(), IndexSchema.PUBLISHED_AT);
        return new DoubleValues() {
            @Override
            public double doubleValue() throws IOException {
                double age = Math.max(0, settings.nowMillis() - published.nextValue());
                return 1 + settings.weight() * Math.pow(2, -age / settings.halfLifeMillis());
            }

            @Override
            public boolean advanceExact(int doc) throws IOException {
                return published.advanceExact(doc);
            }
        };
    }

    @Override
    public boolean needsScores() {
        return false;
    }

    @Override
    public DoubleValuesSource rewrite(IndexSearcher searcher) {
        return this;
    }

    @Override
    public boolean isCacheable(LeafReaderContext context) {
        return false;
    }

    @Override
    public int hashCode() {
        return settings.hashCode();
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof RecencyBoost boost && boost.settings.equals(settings);
    }

    @Override
    public String toString() {
        return "recency" + settings;
    }
}
