package newssearch.common;

import io.javalin.Javalin;
import io.javalin.config.RoutesConfig;
import java.util.Map;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** An application's HTTP API. Separate from {@link OpsServer}, so a public API never exposes metrics. */
public final class ApiServer implements AutoCloseable {

    public static final String LOCALHOST = "127.0.0.1";

    private static final Logger LOG = LoggerFactory.getLogger(ApiServer.class);

    private final Javalin app;

    /** @param host the address to listen on: {@link #LOCALHOST}, or 0.0.0.0 for every network */
    public ApiServer(String host, int port, Consumer<RoutesConfig> routes) {
        app = Javalin.create(config -> {
            config.startup.showJavalinBanner = false;
            config.routes.exception(Exception.class, (e, ctx) -> {
                LOG.error("{} {} failed", ctx.method(), ctx.path(), e);
                Json.respond(ctx, 500, Map.of("error", "Internal error"));
            });
            routes.accept(config.routes);
        });
        app.start(host, port);
    }

    public int port() {
        return app.port();
    }

    @Override
    public void close() {
        app.stop();
    }
}
