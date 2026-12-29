package newssearch.indexer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import newssearch.common.InMemoryObjectStore;
import newssearch.common.ManualTime;
import newssearch.common.MessageHandler.Position;
import newssearch.common.ObjectStore;
import newssearch.proto.v1.Article;
import newssearch.proto.v1.IndexingOrder;
import org.junit.jupiter.api.Test;

class IndexingOrderProcessorTest {

    private final InMemoryArticleIndex index = new InMemoryArticleIndex();
    private final InMemoryObjectStore store = new InMemoryObjectStore();
    private final ManualTime time = new ManualTime(Instant.EPOCH);
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final IndexingOrderProcessor processor = new IndexingOrderProcessor(index, store, time, metrics);

    private static IndexingOrder order(String id) {
        return IndexingOrder.newBuilder().setDocId(id).setArticleKey("parsed/" + id).build();
    }

    private void handle(String id, String hash) throws Exception {
        store.put("parsed/" + id, Article.newBuilder().setDocId(id).setContentHash(hash).build().toByteArray());
        processor.handle(order(id), new Position(0, 0));
    }

    @Test
    void commitsAfterFiveSeconds() throws Exception {
        handle("a", "1");
        assertThat(processor.checkpoint(Map.of(0, 1L))).isEmpty();

        time.advance(IndexingOrderProcessor.COMMIT_INTERVAL);

        assertThat(processor.checkpoint(Map.of(0, 1L))).containsEntry(0, 1L);
        assertThat(index.committed()).containsOnlyKeys("a");
        assertThat(processor.startOffsets()).hasValue(Map.of(0, 1L));
    }

    @Test
    void commitsEarlyWhenThereIsMuchToDo() throws Exception {
        for (int i = 0; i < IndexingOrderProcessor.COMMIT_SIZE; i++) {
            handle("a" + i, "hash" + i);
        }
        assertThat(processor.checkpoint(Map.of(0, 1000L))).isNotEmpty();
    }

    @Test
    void keepsTheOffsetsOfQuietPartitions() throws Exception {
        index.commit(Map.of(0, 7L, 1, 3L));
        handle("a", "1");
        time.advance(IndexingOrderProcessor.COMMIT_INTERVAL);

        processor.checkpoint(Map.of(1, 4L));

        assertThat(index.committedOffsets()).isEqualTo(Map.of(0, 7L, 1, 4L));
    }

    @Test
    void skipsCopiesAndMissingArticles() throws Exception {
        handle("a", "same");
        handle("copy", "same");
        processor.handle(order("missing"), new Position(0, 2));
        time.advance(IndexingOrderProcessor.COMMIT_INTERVAL);
        processor.checkpoint(Map.of(0, 3L));

        assertThat(index.committed()).containsOnlyKeys("a");
        for (String result : List.of("indexed", "duplicate", "missing")) {
            assertThat(metrics.get("index.articles").tag("result", result).counter().count()).as(result).isEqualTo(1);
        }
    }

    @Test
    void tellsKafkaOnlyWhatTheIndexHasSaved() throws Exception {
        index.commit(Map.of(0, 7L)); // saved by an earlier run, which crashed before telling Kafka
        assertThat(processor.checkpoint(Map.of())).isEqualTo(Map.of(0, 7L));

        handle("a", "1");

        assertThat(processor.checkpoint(Map.of(0, 8L))).isEqualTo(Map.of(0, 7L)); // read, but not saved yet
        time.advance(IndexingOrderProcessor.COMMIT_INTERVAL);
        assertThat(processor.checkpoint(Map.of(0, 8L))).isEqualTo(Map.of(0, 8L));
    }

    @Test
    void measuresTheIndex() throws Exception {
        handle("a", "1");
        assertThat(metrics.get("index.uncommitted.messages").gauge().value()).isEqualTo(1);
        time.advance(IndexingOrderProcessor.COMMIT_INTERVAL);
        processor.checkpoint(Map.of(0, 1L));

        assertThat(metrics.get("index.documents").gauge().value()).isEqualTo(1);
        assertThat(metrics.get("index.uncommitted.messages").gauge().value()).isZero();
        assertThat(metrics.get("index.commit").timer().count()).isEqualTo(1);
        assertThat(metrics.get("index.saved.offset").tag("partition", "0").gauge().value()).isEqualTo(1);
        assertThat(metrics.get("index.saved.offset").tag("partition", "1").gauge().value()).isNaN();
    }

    @Test
    void reportsStorageFailuresSoTheMessageIsTriedAgain() throws Exception {
        ObjectStore broken = mock(ObjectStore.class);
        when(broken.get(any())).thenThrow(new IOException("R2 is down"));

        assertThatThrownBy(() -> new IndexingOrderProcessor(index, broken, time, metrics).handle(order("a"), new Position(0, 0)))
                .isInstanceOf(IOException.class);
    }
}
