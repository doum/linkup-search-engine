package newssearch.crawler;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import newssearch.common.EventPublisher;
import newssearch.common.Times;
import newssearch.common.Topic;
import newssearch.proto.v1.ActiveOrder;
import newssearch.proto.v1.CrawlEvent;
import newssearch.proto.v1.CrawlOrder;
import newssearch.proto.v1.Heartbeat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Tells the manager regularly that this crawler is alive, and which orders it is working on. */
final class HeartbeatSender {

    private static final Logger LOG = LoggerFactory.getLogger(HeartbeatSender.class);
    static final Duration RETRY = Duration.ofSeconds(10);

    private final EventPublisher publisher;
    private final Clock clock;
    private final String name;
    private final String crawlerId;
    private final Duration interval;
    private final Supplier<List<CrawlOrder>> orders;
    private final BooleanSupplier working;
    private Instant next = Instant.MIN;

    /** @param working false if this crawler can't take orders any more: it then stays silent, to be replaced */
    HeartbeatSender(EventPublisher publisher, Clock clock, String name, String crawlerId, Duration interval,
            Supplier<List<CrawlOrder>> orders, BooleanSupplier working) {
        this.publisher = publisher;
        this.clock = clock;
        this.name = name;
        this.crawlerId = crawlerId;
        this.interval = interval;
        this.orders = orders;
        this.working = working;
    }

    /** Sends a heartbeat if one is due. The first is due at once. Called about every second. */
    synchronized void tick() throws InterruptedException {
        Instant now = clock.instant();
        if (now.isBefore(next) || !working.getAsBoolean()) {
            return;
        }
        next = now.plus(send(false) ? interval : RETRY);
    }

    /** Tells the manager not to miss this crawler. */
    synchronized void stopping() throws InterruptedException {
        send(true);
    }

    private boolean send(boolean stopping) throws InterruptedException {
        Heartbeat.Builder heartbeat = Heartbeat.newBuilder().setCrawlerName(name)
                .setIntervalS((int) interval.toSeconds()).setStopping(stopping);
        for (CrawlOrder order : orders.get()) {
            heartbeat.addOrders(ActiveOrder.newBuilder().setOrderId(order.getOrderId()).setAttempt(order.getAttempt()));
        }
        CrawlEvent event = CrawlEvent.newBuilder().setEventId(UUID.randomUUID().toString()).setCrawlerId(crawlerId)
                .setOccurredAt(Times.toProto(clock.instant())).setHeartbeat(heartbeat).build();
        try {
            publisher.publish(Topic.CRAWL_EVENTS, name, event).get(15, TimeUnit.SECONDS);
            return true;
        } catch (InterruptedException e) {
            throw e;
        } catch (Exception e) {
            LOG.warn("Could not send a heartbeat: {}", e.toString());
            return false;
        }
    }
}
