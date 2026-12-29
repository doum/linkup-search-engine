package newssearch.indexer;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import newssearch.common.MessageProcessor;
import newssearch.common.ObjectStore;
import newssearch.common.Topic;
import newssearch.proto.v1.Article;
import newssearch.proto.v1.IndexingOrder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Adds articles to the index. Offsets are saved in the index itself, in the same commit as the articles,
 * so after a crash exactly the uncommitted messages are read again. Kafka is only told about offsets that
 * were read back from the index, so its view never runs ahead of what is really indexed.
 */
public final class IndexingOrderProcessor implements MessageProcessor<IndexingOrder> {

    private static final Logger LOG = LoggerFactory.getLogger(IndexingOrderProcessor.class);
    static final Duration COMMIT_INTERVAL = Duration.ofSeconds(5);
    static final int COMMIT_SIZE = 1000;

    private final ArticleIndex index;
    private final ObjectStore store;
    private final Clock clock;
    private Instant lastCommit;
    private volatile int uncommitted;
    private final MeterRegistry metrics;
    private final Timer commits;

    public IndexingOrderProcessor(ArticleIndex index, ObjectStore store, Clock clock, MeterRegistry metrics) {
        this.index = index;
        this.store = store;
        this.clock = clock;
        this.lastCommit = clock.instant();
        this.metrics = metrics;
        this.commits = Timer.builder("index.commit").register(metrics);
        Gauge.builder("index.documents", () -> index.stats().documents()).register(metrics);
        Gauge.builder("index.deleted.documents", () -> index.stats().deletedDocuments()).register(metrics);
        Gauge.builder("index.segments", () -> index.stats().segments()).register(metrics);
        Gauge.builder("index.size", () -> index.stats().sizeBytes()).baseUnit("bytes").register(metrics);
        Gauge.builder("index.uncommitted.messages", () -> uncommitted).register(metrics);
        for (String result : List.of("indexed", "duplicate", "missing")) {
            metrics.counter("index.articles", "result", result); // visible as 0 before the first one
        }
        for (int i = 0; i < Topic.INDEXING_ORDERS.partitions(); i++) {
            int partition = i;
            // Compared with Kafka's committed offset: the two must agree. No value until something was saved.
            Gauge.builder("index.saved.offset", () -> savedOffset(partition))
                    .tag("topic", Topic.INDEXING_ORDERS.name()).tag("partition", "" + partition).register(metrics);
        }
    }

    private double savedOffset(int partition) {
        Long saved = index.committedOffsets().get(partition);
        return saved == null ? Double.NaN : saved;
    }

    private void count(String result) {
        metrics.counter("index.articles", "result", result).increment();
    }

    @Override
    public Optional<Map<Integer, Long>> startOffsets() throws IOException {
        return Optional.of(index.committedOffsets());
    }

    @Override
    public void handle(IndexingOrder order, Position position) throws IOException {
        uncommitted++;
        Optional<byte[]> content = store.get(order.getArticleKey());
        if (content.isEmpty()) {
            LOG.error("Skipped {}: {} doesn't exist", order.getDocId(), order.getArticleKey());
            count("missing");
            return;
        }
        Article article = Article.parseFrom(content.get());
        if (index.hasDuplicate(article.getContentHash(), article.getDocId())) {
            LOG.info("Skipped {}: another article has the same content", article.getUrl());
            count("duplicate");
            return;
        }
        index.upsert(article);
        count("indexed");
    }

    @Override
    public Map<Integer, Long> checkpoint(Map<Integer, Long> nextOffsets) throws IOException {
        boolean due = uncommitted >= COMMIT_SIZE || !clock.instant().isBefore(lastCommit.plus(COMMIT_INTERVAL));
        if (uncommitted == 0 || !due) {
            return index.committedOffsets();
        }
        // Partitions without new messages keep the offsets that they had.
        Map<Integer, Long> offsets = new HashMap<>(index.committedOffsets());
        offsets.putAll(nextOffsets);
        Timer.Sample timer = Timer.start(metrics);
        index.commit(offsets);
        timer.stop(commits);
        LOG.info("Committed after {} messages", uncommitted);
        uncommitted = 0;
        lastCommit = clock.instant();
        return index.committedOffsets();
    }
}
