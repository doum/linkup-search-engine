package newssearch.common;

import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;

/** Checks in the background whether Kafka answers, so health requests never block. */
public final class KafkaHealth implements BooleanSupplier, AutoCloseable {

    private final Admin admin;
    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon().name("kafka-health").factory());
    private volatile boolean healthy;

    public KafkaHealth(String bootstrapServers) {
        admin = Admin.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 2000,
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 3000));
        scheduler.scheduleWithFixedDelay(this::check, 0, 5, TimeUnit.SECONDS);
    }

    private void check() {
        try {
            healthy = !admin.describeCluster().nodes().get().isEmpty();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            healthy = false;
        }
    }

    /** Waits until Kafka answers. The ID changes when its data is deleted, which makes old offsets meaningless. */
    public String awaitClusterId() throws InterruptedException {
        while (true) {
            try {
                return admin.describeCluster().clusterId().get();
            } catch (java.util.concurrent.ExecutionException e) {
                Thread.sleep(1000);
            }
        }
    }

    @Override
    public boolean getAsBoolean() {
        return healthy;
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
        admin.close(java.time.Duration.ofSeconds(1));
    }
}
