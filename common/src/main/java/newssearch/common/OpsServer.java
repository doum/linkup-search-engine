package newssearch.common;

import io.javalin.Javalin;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;

/** The operational state of a process: /health and /metrics. Every service has one, on localhost only. */
public final class OpsServer implements AutoCloseable {

    private final Javalin app;

    /** @param checks what must be true for this service to do its job, by name */
    public OpsServer(String service, int port, PrometheusMeterRegistry metrics, Map<String, BooleanSupplier> checks) {
        app = Javalin.create(config -> {
            config.startup.showJavalinBanner = false;
            config.routes.get("/metrics", ctx -> ctx.contentType("text/plain; version=0.0.4").result(metrics.scrape()));
            config.routes.get("/health", ctx -> {
                var results = new TreeMap<String, String>();
                checks.forEach((check, healthy) -> results.put(check, healthy.getAsBoolean() ? "UP" : "DOWN"));
                boolean up = !results.containsValue("DOWN");
                Json.respond(ctx, up ? 200 : 503,
                        Map.of("service", service, "status", up ? "UP" : "DOWN", "checks", results));
            });
        });
        app.start(ApiServer.LOCALHOST, port);
    }

    public int port() {
        return app.port();
    }

    @Override
    public void close() {
        app.stop();
    }
}
