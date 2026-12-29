package newssearch.indexer;

import java.io.IOException;
import java.util.Map;
import newssearch.proto.v1.Article;

/** The searchable index. Changes only become durable and visible at {@link #commit}. */
public interface ArticleIndex extends AutoCloseable {

    /** Adds the article, replacing any earlier version with the same doc_id. */
    void upsert(Article article) throws IOException;

    /** True if a different article has the same content, including uncommitted ones. */
    boolean hasDuplicate(String contentHash, String docId) throws IOException;

    /** Saves all changes together with the next Kafka offset to read, by partition. Both are saved, or neither is. */
    void commit(Map<Integer, Long> nextOffsets) throws IOException;

    /** The offsets saved by the last commit; empty for a new index. May be called by any thread. */
    Map<Integer, Long> committedOffsets();

    /** @param documents how many can be found
     *  @param deletedDocuments replaced ones that still take up space */
    record Stats(int documents, int deletedDocuments, int segments, long sizeBytes) {}

    /** The state at the last commit. May be called by any thread. */
    Stats stats();

    /** Closes without committing. */
    @Override
    void close() throws IOException;
}
