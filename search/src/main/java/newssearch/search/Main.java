package newssearch.search;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.io.IOException;
import java.time.Clock;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import newssearch.common.ApiServer;
import newssearch.common.Env;
import newssearch.common.Metrics;
import newssearch.common.OpsServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Connects the real implementations and starts the public search application. */
public final class Main {

    private static final Logger LOG = LoggerFactory.getLogger(Main.class);
    private static final int REFRESH_SECONDS = 5;

    private Main() {}

    static void main(String[] args) throws Exception {
        PrometheusMeterRegistry metrics = Metrics.forService("search");
        LuceneArticleSearcher searcher = new LuceneArticleSearcher(
                Env.dataFolder().resolve("index"), LuceneArticleSearcher.Ranking.DEFAULT, Clock.systemUTC());
        Gauge.builder("search.documents", searcher::documents).register(metrics);
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
        timer.scheduleWithFixedDelay(() -> {
            try {
                searcher.refresh();
            } catch (IOException | RuntimeException e) {
                // Caught, because the timer would otherwise stop for good. Searches use the previous version.
                LOG.error("Refreshing the index failed, trying again", e);
            }
        }, REFRESH_SECONDS, REFRESH_SECONDS, TimeUnit.SECONDS);

        OpsServer ops = new OpsServer("search", Env.getInt("OPS_PORT", 8092), metrics, Map.of());
        // Public: reachable from other machines unless API_HOST says otherwise.
        ApiServer api = new ApiServer(Env.get("API_HOST", "0.0.0.0"), Env.getInt("API_PORT", 8080),
                new SearchApi(searcher, metrics)::register);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            api.close();
            timer.close();
            try {
                searcher.close();
            } catch (IOException e) {
                LOG.warn("Closing the index failed", e);
            }
            ops.close();
        }));
    }
}
