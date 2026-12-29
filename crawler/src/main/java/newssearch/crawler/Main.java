package newssearch.crawler;

import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import newssearch.common.Env;
import newssearch.common.KafkaEventPublisher;
import newssearch.common.KafkaHealth;
import newssearch.common.KafkaSubscriber;
import newssearch.common.Metrics;
import newssearch.common.ObjectStore;
import newssearch.common.OpsServer;
import newssearch.common.Sleeper;
import newssearch.common.Topic;
import newssearch.proto.v1.CrawlOrder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Connects the real implementations and starts the process. It has no API, only its operational state. */
public final class Main {

    private static final Logger LOG = LoggerFactory.getLogger(Main.class);
    /** The name that sites can use in their robots.txt. */
    private static final String ROBOT_NAME = "news-search-crawler";
    private static final int PARALLEL_ORDERS = 8;
    private static final int HEARTBEAT_SECONDS = 300;

    private Main() {}

    static void main(String[] args) {
        Clock clock = Clock.systemUTC();
        PrometheusMeterRegistry metrics = Metrics.forService("crawler");
        ObjectStore store = Env.objectStore();
        KafkaHealth kafka = new KafkaHealth(Env.kafka());
        KafkaEventPublisher publisher = new KafkaEventPublisher(Env.kafka());
        String crawlerId = UUID.randomUUID().toString();
        SiteAccess site = new SiteAccess(
                new OkHttpPageFetcher(ROBOT_NAME + "/0.1", clock), ROBOT_NAME, clock, Sleeper.SYSTEM, metrics);
        CrawlOrderProcessor processor = new CrawlOrderProcessor(new OrderRunner(
                site, new JsoupArticleParser(), store, publisher, clock, crawlerId, metrics), PARALLEL_ORDERS, clock, metrics);
        KafkaSubscriber<CrawlOrder> orders = new KafkaSubscriber<>(Env.kafka(), Topic.CRAWL_ORDERS, processor, metrics);

        HeartbeatSender heartbeat = new HeartbeatSender(publisher, clock, Env.get("CRAWLER_NAME", crawlerId), crawlerId,
                Duration.ofSeconds(Env.getInt("HEARTBEAT_SECONDS", HEARTBEAT_SECONDS)), processor::runningOrders, orders);
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
        timer.scheduleWithFixedDelay(() -> {
            try {
                processor.stopStuckOrders();
                heartbeat.tick();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException e) {
                // Caught, because the timer would otherwise stop for good.
                LOG.error("The heartbeat failed, trying again", e);
            }
        }, 0, 1, TimeUnit.SECONDS);
        OpsServer ops = new OpsServer("crawler", Env.getInt("OPS_PORT", 8101), metrics, Map.of("kafka", kafka, "orders", orders));

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            timer.shutdownNow();
            orders.close();
            processor.close();
            try {
                heartbeat.stopping();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            publisher.close();
            ops.close();
            kafka.close();
        }));
    }
}
