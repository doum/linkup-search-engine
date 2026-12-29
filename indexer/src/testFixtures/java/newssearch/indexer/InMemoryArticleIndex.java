package newssearch.indexer;

import java.util.HashMap;
import java.util.Map;
import newssearch.proto.v1.Article;

public final class InMemoryArticleIndex implements ArticleIndex {

    private final Map<String, Article> pending = new HashMap<>();
    private Map<String, Article> committed = Map.of();
    private Map<Integer, Long> offsets = Map.of();

    @Override
    public void upsert(Article article) {
        pending.put(article.getDocId(), article);
    }

    @Override
    public boolean hasDuplicate(String contentHash, String docId) {
        return pending.values().stream()
                .anyMatch(a -> a.getContentHash().equals(contentHash) && !a.getDocId().equals(docId));
    }

    @Override
    public void commit(Map<Integer, Long> nextOffsets) {
        committed = Map.copyOf(pending);
        offsets = Map.copyOf(nextOffsets);
    }

    @Override
    public Map<Integer, Long> committedOffsets() {
        return offsets;
    }

    @Override
    public Stats stats() {
        return new Stats(committed.size(), 0, 1, committed.size());
    }

    /** What a search would see. */
    public Map<String, Article> committed() {
        return committed;
    }

    /** Loses uncommitted changes, as a crash would. */
    @Override
    public void close() {
        pending.clear();
        pending.putAll(committed);
    }
}
