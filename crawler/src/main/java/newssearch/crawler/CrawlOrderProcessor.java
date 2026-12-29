package newssearch.crawler;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import newssearch.common.MessageProcessor;
import newssearch.common.Times;
import newssearch.proto.v1.CrawlOrder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Takes orders from Kafka and runs several at once, each for a different site. */
final class CrawlOrderProcessor implements MessageProcessor<CrawlOrder>, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(CrawlOrderProcessor.class);
    /** Before the manager's own limit, so that a stuck order ends here before it starts elsewhere. */
    static final Duration PROGRESS_LIMIT = Duration.ofMinutes(10);
    private static final Duration STOP_LIMIT = Duration.ofSeconds(10);

    private static final class Running {
        final CrawlOrder order;
        volatile Instant lastProgress;
        volatile Thread thread;

        Running(CrawlOrder order, Instant now) {
            this.order = order;
            this.lastProgress = now;
        }
    }

    private final OrderRunner runner;
    private final Clock clock;
    private final Semaphore slots;
    private final Map<String, Running> running = new ConcurrentHashMap<>();

    CrawlOrderProcessor(OrderRunner runner, int parallelOrders, Clock clock, MeterRegistry metrics) {
        this.runner = runner;
        this.clock = clock;
        this.slots = new Semaphore(parallelOrders);
        Gauge.builder("crawler.running.orders", () -> parallelOrders - slots.availablePermits()).register(metrics);
        Gauge.builder("crawler.order.slots", () -> parallelOrders).register(metrics);
    }

    @Override
    public boolean ready() {
        return slots.availablePermits() > 0;
    }

    /** Returns once the manager can know that the order was started. From then on, retries are up to the manager. */
    @Override
    public void handle(CrawlOrder order, Position position) throws Exception {
        if (order.hasExpiresAt() && clock.instant().isAfter(Times.fromProto(order.getExpiresAt()))) {
            LOG.info("Dropped order {}: it expired, so the manager sends it again", order.getOrderId());
            return;
        }
        Running known = running.get(order.getOrderId());
        if (known != null && known.order.getAttempt() >= order.getAttempt()) {
            LOG.info("Ignored a second copy of order {}", order.getOrderId());
            return;
        }
        slots.acquire();
        boolean started = false;
        try {
            runner.reportStarted(order);
            Running current = new Running(order, clock.instant());
            // Set before it is visible in the map, so that it can always be interrupted.
            current.thread = Thread.ofVirtual().name("order-" + order.getOrderId()).unstarted(() -> {
                try {
                    runner.run(order, () -> current.lastProgress = clock.instant());
                } finally {
                    running.remove(order.getOrderId(), current);
                    slots.release();
                }
            });
            Running replaced = running.put(order.getOrderId(), current);
            if (replaced != null) {
                LOG.warn("Order {} was sent again: stopping the earlier attempt", order.getOrderId());
                replaced.thread.interrupt();
            }
            current.thread.start();
            started = true;
        } finally {
            if (!started) {
                slots.release();
            }
        }
    }

    List<CrawlOrder> runningOrders() {
        return running.values().stream().map(current -> current.order).toList();
    }

    /** Ends orders that hang. They then report that they failed. */
    void stopStuckOrders() {
        Instant limit = clock.instant().minus(PROGRESS_LIMIT);
        for (Running current : running.values()) {
            if (current.lastProgress.isBefore(limit)) {
                LOG.warn("Order {} made no progress since {}: stopping it", current.order.getOrderId(), current.lastProgress);
                current.thread.interrupt();
            }
        }
    }

    /** Interrupts running orders, which then report that they were cut off. */
    @Override
    public void close() {
        List<Running> stopping = List.copyOf(running.values());
        stopping.forEach(current -> current.thread.interrupt());
        long deadline = System.nanoTime() + STOP_LIMIT.toNanos();
        try {
            for (Running current : stopping) {
                current.thread.join(Duration.ofNanos(Math.max(0, deadline - System.nanoTime())));
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
