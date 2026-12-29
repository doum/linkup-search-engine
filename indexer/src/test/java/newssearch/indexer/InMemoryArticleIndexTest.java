package newssearch.indexer;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import newssearch.proto.v1.Article;
import org.junit.jupiter.api.Test;

class InMemoryArticleIndexTest {

    private final InMemoryArticleIndex index = new InMemoryArticleIndex();

    private static Article article(String id, String hash) {
        return Article.newBuilder().setDocId(id).setContentHash(hash).build();
    }

    @Test
    void crashLosesArticlesAndOffsetsTogether() {
        index.upsert(article("a", "h1"));
        index.commit(Map.of(0, 1L));
        index.upsert(article("b", "h2"));
        index.close();

        assertThat(index.committed()).containsOnlyKeys("a");
        assertThat(index.committedOffsets()).containsExactly(Map.entry(0, 1L));
        assertThat(index.hasDuplicate("h2", "x")).isFalse();
    }

    @Test
    void anArticleIsNotItsOwnDuplicate() {
        index.upsert(article("a", "h1"));

        assertThat(index.hasDuplicate("h1", "a")).isFalse();
        assertThat(index.hasDuplicate("h1", "b")).isTrue();
    }
}
