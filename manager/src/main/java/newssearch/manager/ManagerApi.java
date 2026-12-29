package newssearch.manager;

import io.javalin.config.RoutesConfig;
import io.javalin.http.Context;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import newssearch.common.Json;
import newssearch.manager.CrawlAdmin.AlreadyRunningException;
import newssearch.manager.CrawlAdmin.Job;
import newssearch.manager.CrawlAdmin.Mode;
import newssearch.manager.CrawlAdmin.NoFeedsException;
import newssearch.manager.CrawlAdmin.UnknownSourceException;

/** Private API for operating the crawls. It has no sign-in, so it must only listen on localhost. */
public final class ManagerApi {

    private static final Set<String> LOCAL_NAMES = Set.of("localhost", "127.0.0.1");
    private static final int DEFAULT_LIMIT = 20;
    private static final int MAX_LIMIT = 200;

    private final CrawlAdmin admin;

    public ManagerApi(CrawlAdmin admin) {
        this.admin = admin;
    }

    public void register(RoutesConfig routes) {
        routes.before("/api/*", ManagerApi::refuseWebPages);
        routes.get("/api/v1/sources", ctx -> Json.respond(ctx, 200, Map.of("sources",
                admin.sources().stream().map(s -> new SourceView(s.id(), s.name(), s.enabled(), text(s.nextRunAt()))).toList())));
        routes.post("/api/v1/sources/{id}/enable", ctx -> setEnabled(ctx, true));
        routes.post("/api/v1/sources/{id}/disable", ctx -> setEnabled(ctx, false));
        routes.post("/api/v1/sources/{id}/jobs", this::startJob);
        routes.get("/api/v1/jobs", this::listJobs);
        routes.get("/api/v1/jobs/{id}", this::showJob);

        routes.exception(NoFeedsException.class, (e, ctx) -> error(ctx, 409, "The source has no feeds for this mode"));
        routes.exception(UnknownSourceException.class, (e, ctx) -> error(ctx, 404, "Unknown source"));
        routes.exception(AlreadyRunningException.class,
                (e, ctx) -> error(ctx, 409, "The source already has a running job of this mode"));
    }

    private record SourceView(String id, String name, boolean enabled, String nextRunAt) {}

    private record JobView(String id, String sourceId, String mode, String state, String createdAt, String finishedAt,
            int urlsFetched, int urlsFailed, int urlsSkipped, String error) {
        static JobView of(Job job) {
            return new JobView(job.id(), job.sourceId(), job.mode().name(), job.state().name(), text(job.createdAt()),
                    text(job.finishedAt()), job.urlsFetched(), job.urlsFailed(), job.urlsSkipped(), job.error());
        }
    }

    /**
     * Listening on localhost keeps other machines out, but not web pages open in a browser on this
     * one. Those send an Origin header, or a foreign Host if they point their own name at 127.0.0.1.
     */
    private static void refuseWebPages(Context ctx) {
        String host = ctx.host();
        String name = host == null ? "" : host.replaceFirst(":\\d+$", "");
        if (!LOCAL_NAMES.contains(name) || ctx.header("Origin") != null) {
            error(ctx, 403, "Only local tools may use this API");
            ctx.skipRemainingHandlers();
        }
    }

    private void setEnabled(Context ctx, boolean enabled) throws Exception {
        admin.setEnabled(ctx.pathParam("id"), enabled);
        ctx.status(204);
    }

    private void startJob(Context ctx) throws Exception {
        String mode = ctx.queryParam("mode");
        switch (mode == null ? "incremental" : mode) {
            case "incremental" -> startJob(ctx, Mode.INCREMENTAL);
            case "initial" -> startJob(ctx, Mode.INITIAL);
            default -> error(ctx, 400, "mode must be incremental or initial");
        }
    }

    private void startJob(Context ctx, Mode mode) throws Exception {
        Json.respond(ctx, 202, JobView.of(admin.startJob(ctx.pathParam("id"), mode)));
    }

    private void listJobs(Context ctx) throws Exception {
        int limit = DEFAULT_LIMIT;
        String value = ctx.queryParam("limit");
        if (value != null) {
            try {
                limit = Integer.parseInt(value);
            } catch (NumberFormatException e) {
                limit = 0;
            }
        }
        if (limit < 1 || limit > MAX_LIMIT) {
            error(ctx, 400, "limit must be a number from 1 to " + MAX_LIMIT);
            return;
        }
        Json.respond(ctx, 200, Map.of("jobs",
                admin.jobs(ctx.queryParam("source"), limit).stream().map(JobView::of).toList()));
    }

    private void showJob(Context ctx) throws Exception {
        var job = admin.job(ctx.pathParam("id"));
        if (job.isPresent()) {
            Json.respond(ctx, 200, JobView.of(job.get()));
        } else {
            error(ctx, 404, "Unknown job");
        }
    }

    private static void error(Context ctx, int status, String message) {
        Json.respond(ctx, status, Map.of("error", message));
    }

    private static String text(Instant instant) {
        return instant == null ? null : instant.toString();
    }
}
