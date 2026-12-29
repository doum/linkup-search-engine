package newssearch.manager;

import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import newssearch.common.ApiServer;
import newssearch.common.Env;
import newssearch.common.KafkaEventPublisher;
import newssearch.common.KafkaHealth;
import newssearch.common.KafkaOffsets;
import newssearch.common.KafkaSubscriber;
import newssearch.common.Metrics;
import newssearch.common.OpsServer;
import newssearch.common.Topic;
import newssearch.proto.v1.CrawlEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Connects the real implementations and starts the private manager application. */
public final class Main {

    private static final Logger LOG = LoggerFactory.getLogger(Main.class);

    private Main() {}

    static void main(String[] args) throws Exception {
        Clock clock = Clock.systemUTC();
        PrometheusMeterRegistry metrics = Metrics.forService("manager");
        Supplier<String> ids = () -> UUID.randomUUID().toString();

        SqliteCrawlStateStore store = new SqliteCrawlStateStore(Env.dataFolder().resolve("manager/crawl.db"));
        store.saveSources(SourceConfig.read(Path.of(Env.get("SOURCES_FILE", "config/sources.yaml"))), clock.instant());

        KafkaHealth kafka = new KafkaHealth(Env.kafka());
        KafkaEventPublisher publisher = new KafkaEventPublisher(Env.kafka());
        KafkaOffsets offsets = KafkaOffsets.watch(Env.kafka(), metrics);
        CrawlEventHandler handler = new CrawlEventHandler(store, clock, metrics);
        KafkaSubscriber<CrawlEvent> events = new KafkaSubscriber<>(Env.kafka(), Topic.CRAWL_EVENTS, handler, metrics);

        CrawlScheduler scheduler = new CrawlScheduler(store, publisher, clock, ids);
        CrawlMonitor monitor = new CrawlMonitor(store, handler, respawner(), kafka, clock, metrics);
        CrawlMetrics state = new CrawlMetrics(store, monitor, clock, metrics);
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
        repeat(timer, 1, "Monitoring", monitor::check);
        repeat(timer, 1, "Scheduling", scheduler::tick);
        repeat(timer, 5, "Measuring", state::update);

        OpsServer ops = new OpsServer("manager", Env.getInt("OPS_PORT", 8091), metrics, Map.of("kafka", kafka, "events", events));
        // Deliberately not configurable: the API has no sign-in.
        ApiServer api = new ApiServer(ApiServer.LOCALHOST, Env.getInt("API_PORT", 8081),
                new ManagerApi(new StoredCrawlAdmin(store, clock, ids))::register);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            api.close();
            timer.shutdownNow();
            events.close();
            publisher.close();
            offsets.close();
            store.close();
            ops.close();
            kafka.close();
        }));
    }

    private interface Task {
        void run() throws Exception;
    }

    private static void repeat(ScheduledExecutorService timer, int seconds, String name, Task task) {
        timer.scheduleWithFixedDelay(() -> {
            try {
                task.run();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                // Caught, because the timer would otherwise stop for good.
                LOG.error("{} failed, trying again", name, e);
            }
        }, 0, seconds, TimeUnit.SECONDS);
    }

    /** Without the launcher, for example in production, restarting processes is the job of systemd or Kubernetes. */
    private static CrawlerRespawner respawner() {
        String arguments = Env.get("RESPAWN_ARGUMENTS", "");
        if (!arguments.isEmpty()) {
            return new LauncherRespawner(Path.of(arguments));
        }
        return crawler -> {
            throw new IOException("Respawning is not configured");
        };
    }
}
