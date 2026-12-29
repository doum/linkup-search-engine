package newssearch.indexer;

import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Clock;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import newssearch.common.Env;
import newssearch.common.KafkaHealth;
import newssearch.common.KafkaSubscriber;
import newssearch.common.Metrics;
import newssearch.common.ObjectStore;
import newssearch.common.OpsServer;
import newssearch.common.Topic;
import newssearch.proto.v1.IndexingOrder;

/** Connects the real implementations and starts the process. It has no API, only its operational state. */
public final class Main {

    private Main() {}

    static void main(String[] args) throws Exception {
        PrometheusMeterRegistry metrics = Metrics.forService("indexer");
        ObjectStore store = Env.objectStore();
        KafkaHealth kafka = new KafkaHealth(Env.kafka());
        AtomicReference<KafkaSubscriber<IndexingOrder>> orders = new AtomicReference<>();
        // Started first, so that waiting for Kafka is visible from outside.
        OpsServer ops = new OpsServer("indexer", Env.getInt("OPS_PORT", 8093), metrics, Map.of(
                "kafka", kafka, "orders", () -> orders.get() != null && orders.get().getAsBoolean()));

        LuceneArticleIndex index = new LuceneArticleIndex(Env.dataFolder().resolve("index"), kafka.awaitClusterId());
        orders.set(new KafkaSubscriber<>(Env.kafka(), Topic.INDEXING_ORDERS,
                new IndexingOrderProcessor(index, store, Clock.systemUTC(), metrics), metrics));

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            orders.get().close();
            try {
                index.close();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            } finally {
                ops.close();
                kafka.close();
            }
        }));
    }
}
