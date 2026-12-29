package newssearch.common;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class OpsServerTest {

    private final AtomicBoolean kafkaUp = new AtomicBoolean(true);
    private final PrometheusMeterRegistry metrics = Metrics.forService("demo");
    private final OpsServer server = new OpsServer("demo", 0, metrics, Map.of("kafka", kafkaUp::get));

    @AfterEach
    void stop() {
        server.close();
    }

    @Test
    void healthFollowsItsChecks() throws Exception {
        assertThat(get("/health").statusCode()).isEqualTo(200);
        kafkaUp.set(false);
        var response = get("/health");
        assertThat(response.statusCode()).isEqualTo(503);
        assertThat(response.body()).contains("\"kafka\":\"DOWN\"");
    }

    @Test
    void exposesJvmAndServiceMetrics() throws Exception {
        metrics.counter("demo.events").increment();

        assertThat(get("/metrics").body())
                .contains("jvm_memory_used_bytes{", "demo_events_total{service=\"demo\"} 1.0");
    }

    private HttpResponse<String> get(String path) throws Exception {
        try (var client = HttpClient.newHttpClient()) {
            var uri = URI.create("http://127.0.0.1:" + server.port() + path);
            return client.send(HttpRequest.newBuilder(uri).build(), HttpResponse.BodyHandlers.ofString());
        }
    }
}
