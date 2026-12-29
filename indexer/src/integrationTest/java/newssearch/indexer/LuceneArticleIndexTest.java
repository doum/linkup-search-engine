package newssearch.indexer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import newssearch.proto.v1.Article;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.store.FSDirectory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LuceneArticleIndexTest {

    @TempDir Path folder;

    private LuceneArticleIndex open(String cluster) throws IOException {
        return new LuceneArticleIndex(folder, cluster);
    }

    private static Article article(String id, String hash) {
        return Article.newBuilder().setDocId(id).setTitle("Title").setBody("Body").setContentHash(hash).build();
    }

    private int documents() throws IOException {
        try (FSDirectory directory = FSDirectory.open(folder); DirectoryReader reader = DirectoryReader.open(directory)) {
            return reader.numDocs();
        }
    }

    @Test
    void savesArticlesAndOffsetsTogether() throws Exception {
        try (LuceneArticleIndex index = open("k1")) {
            assertThat(index.committedOffsets()).isEmpty();
            index.upsert(article("a", "1"));
            index.commit(Map.of(0, 5L, 11, 7L));
            index.upsert(article("b", "2")); // lost, as in a crash
        }
        try (LuceneArticleIndex index = open("k1")) {
            assertThat(index.committedOffsets()).isEqualTo(Map.of(0, 5L, 11, 7L));
            assertThat(documents()).isEqualTo(1);
            assertThat(index.stats().documents()).isEqualTo(1);
            assertThat(index.stats().sizeBytes()).isPositive();
        }
        try (FSDirectory directory = FSDirectory.open(folder); DirectoryReader reader = DirectoryReader.open(directory)) {
            assertThat(reader.getIndexCommit().getUserData()).containsEntry("indexing_orders:0", "5")
                    .containsEntry("indexing_orders:11", "7");
        }
    }

    @Test
    void ignoresOffsetsOfAnotherKafka() throws Exception {
        try (LuceneArticleIndex index = open("k1")) {
            index.commit(Map.of(0, 5L));
        }
        try (LuceneArticleIndex index = open("k2")) {
            assertThat(index.committedOffsets()).isEmpty();
        }
    }

    @Test
    void replacesArticles() throws Exception {
        try (LuceneArticleIndex index = open("k1")) {
            index.upsert(article("a", "1"));
            index.commit(Map.of());
            index.upsert(article("a", "2"));
            index.commit(Map.of());
            assertThat(documents()).isEqualTo(1);
        }
    }

    @Test
    void findsDuplicatesBeforeAndAfterCommit() throws Exception {
        try (LuceneArticleIndex index = open("k1")) {
            index.upsert(article("a", "1"));
            assertThat(index.hasDuplicate("1", "b")).isTrue();
            assertThat(index.hasDuplicate("1", "a")).isFalse();
            index.commit(Map.of());
            assertThat(index.hasDuplicate("1", "b")).isTrue();
            assertThat(index.hasDuplicate("1", "a")).isFalse();
            assertThat(index.hasDuplicate("2", "b")).isFalse();

            index.upsert(article("a", "2"));
            assertThat(index.hasDuplicate("1", "b")).isFalse(); // no longer its content
        }
    }

    @Test
    void refusesASecondIndexer() throws Exception {
        try (LuceneArticleIndex _ = open("k1")) {
            assertThatThrownBy(() -> open("k1")).isInstanceOf(IOException.class);
        }
    }
}
