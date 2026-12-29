package newssearch.indexer;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import newssearch.common.Times;
import newssearch.common.Topic;
import newssearch.index.IndexSchema;
import newssearch.proto.v1.Article;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KeywordField;
import org.apache.lucene.document.LongField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;

/** Used by one thread, except for the state of the last commit. Lucene's own lock keeps a second indexer from opening the same folder. */
public final class LuceneArticleIndex implements ArticleIndex {

    private static final String CLUSTER_KEY = "kafka_cluster";
    /** Offsets are saved as, for example, {@code indexing_orders:0 = 1501}. */
    private static final String OFFSET_KEY = Topic.INDEXING_ORDERS.name() + ":";
    private static final int SNIPPET_LENGTH = 300;

    private final Directory directory;
    private final IndexWriter writer;
    private final String clusterId;
    /** Content hashes of uncommitted articles, by doc_id. */
    private final Map<String, String> pendingHashes = new HashMap<>();
    private DirectoryReader committed;
    private volatile Map<Integer, Long> committedOffsets = Map.of();
    private volatile Stats stats = new Stats(0, 0, 0, 0);

    /** @param clusterId the Kafka cluster that offsets belong to: those of another cluster mean nothing */
    public LuceneArticleIndex(Path folder, String clusterId) throws IOException {
        Files.createDirectories(folder);
        this.clusterId = clusterId;
        this.directory = FSDirectory.open(folder);
        try {
            this.writer = new IndexWriter(directory,
                    new IndexWriterConfig(IndexSchema.analyzer()).setCommitOnClose(false));
        } catch (IOException | RuntimeException e) {
            directory.close();
            throw e;
        }
        if (DirectoryReader.indexExists(directory)) {
            openCommitted();
        }
    }

    @Override
    public void upsert(Article article) throws IOException {
        Document document = new Document();
        document.add(new StringField(IndexSchema.ID, article.getDocId(), Field.Store.YES));
        document.add(new TextField(IndexSchema.TITLE, article.getTitle(), Field.Store.YES));
        document.add(new TextField(IndexSchema.BODY, article.getBody(), Field.Store.NO));
        document.add(new StoredField(IndexSchema.SNIPPET, snippet(article.getBody())));
        document.add(new StoredField(IndexSchema.URL, article.getUrl()));
        document.add(new KeywordField(IndexSchema.SOURCE, article.getSourceId(), Field.Store.YES));
        document.add(new LongField(IndexSchema.PUBLISHED_AT,
                Times.fromProto(article.getPublishedAt()).toEpochMilli(), Field.Store.YES));
        document.add(new StringField(IndexSchema.CONTENT_HASH, article.getContentHash(), Field.Store.NO));
        writer.updateDocument(new Term(IndexSchema.ID, article.getDocId()), document);
        pendingHashes.put(article.getDocId(), article.getContentHash());
    }

    private static String snippet(String body) {
        String text = body.replaceAll("\\s+", " ").strip();
        if (text.length() <= SNIPPET_LENGTH) {
            return text;
        }
        int space = text.lastIndexOf(' ', SNIPPET_LENGTH);
        return text.substring(0, space > 0 ? space : SNIPPET_LENGTH) + "…";
    }

    @Override
    public boolean hasDuplicate(String contentHash, String docId) throws IOException {
        for (Map.Entry<String, String> pending : pendingHashes.entrySet()) {
            if (pending.getValue().equals(contentHash) && !pending.getKey().equals(docId)) {
                return true;
            }
        }
        if (committed == null) {
            return false;
        }
        IndexSearcher searcher = new IndexSearcher(committed);
        for (ScoreDoc found : searcher.search(new TermQuery(new Term(IndexSchema.CONTENT_HASH, contentHash)), 10).scoreDocs) {
            String id = searcher.storedFields().document(found.doc).get(IndexSchema.ID);
            // If it was changed since the last commit, the check above already covered its new content.
            if (!id.equals(docId) && !pendingHashes.containsKey(id)) {
                return true;
            }
        }
        return false;
    }

    @Override
    public void commit(Map<Integer, Long> nextOffsets) throws IOException {
        Map<String, String> data = new HashMap<>();
        data.put(CLUSTER_KEY, clusterId);
        nextOffsets.forEach((partition, offset) -> data.put(OFFSET_KEY + partition, offset.toString()));
        writer.setLiveCommitData(data.entrySet());
        writer.commit();
        pendingHashes.clear();
        DirectoryReader previous = committed;
        openCommitted();
        if (previous != null) {
            previous.close();
        }
    }

    /** Reads back what was really saved, instead of trusting what was asked for. */
    private void openCommitted() throws IOException {
        committed = DirectoryReader.open(directory);
        committedOffsets = readOffsets(committed.getIndexCommit().getUserData());
        long size = 0;
        for (String file : committed.getIndexCommit().getFileNames()) {
            size += directory.fileLength(file);
        }
        stats = new Stats(committed.numDocs(), committed.numDeletedDocs(), committed.leaves().size(), size);
    }

    private Map<Integer, Long> readOffsets(Map<String, String> data) {
        Map<Integer, Long> offsets = new HashMap<>();
        if (clusterId.equals(data.get(CLUSTER_KEY))) {
            data.forEach((key, value) -> {
                if (key.startsWith(OFFSET_KEY)) {
                    offsets.put(Integer.valueOf(key.substring(OFFSET_KEY.length())), Long.valueOf(value));
                }
            });
        }
        return Map.copyOf(offsets);
    }

    @Override
    public Map<Integer, Long> committedOffsets() {
        return committedOffsets;
    }

    @Override
    public Stats stats() {
        return stats;
    }

    @Override
    public void close() throws IOException {
        try (directory; DirectoryReader _ = committed) {
            writer.rollback();
        }
    }
}
