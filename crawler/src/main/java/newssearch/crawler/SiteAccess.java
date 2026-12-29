package newssearch.crawler;

import crawlercommons.robots.BaseRobotRules;
import crawlercommons.robots.SimpleRobotRulesParser;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import newssearch.common.Sleeper;
import newssearch.crawler.PageFetcher.Failure;
import newssearch.crawler.PageFetcher.NotModified;
import newssearch.crawler.PageFetcher.Page;
import newssearch.crawler.PageFetcher.Request;
import newssearch.crawler.PageFetcher.Result;

/** Every request goes through here: it follows robots.txt and keeps the delay between requests. */
final class SiteAccess {

    private static final Duration ROBOTS_LIFETIME = Duration.ofHours(24);
    private static final Duration ROBOTS_FAILURE_LIFETIME = Duration.ofMinutes(5);

    private static final Duration[] LATENCIES = List.of(100, 250, 500, 1000, 2000, 5000, 10_000, 30_000, 60_000).stream()
            .map(Duration::ofMillis).toArray(Duration[]::new);

    /** The site's robots.txt excludes this page. */
    static final class ForbiddenException extends Exception {}

    private record Robots(BaseRobotRules rules, Instant expiresAt) {}

    private final PageFetcher fetcher;
    private final String robotName;
    private final Clock clock;
    private final Sleeper sleeper;
    private final MeterRegistry metrics;
    private final Map<String, Robots> robots = new ConcurrentHashMap<>();
    private final Map<String, Instant> lastRequests = new ConcurrentHashMap<>();

    SiteAccess(PageFetcher fetcher, String robotName, Clock clock, Sleeper sleeper, MeterRegistry metrics) {
        this.fetcher = fetcher;
        this.robotName = robotName;
        this.clock = clock;
        this.sleeper = sleeper;
        this.metrics = metrics;
    }

    Result fetch(String sourceId, Duration minDelay, Request request) throws InterruptedException, ForbiddenException {
        BaseRobotRules rules = robots(sourceId, minDelay, request);
        if (rules.isDeferVisits()) {
            return new Failure(0, "robots.txt is unavailable", true, null);
        }
        if (!rules.isAllowed(request.uri().toString())) {
            throw new ForbiddenException();
        }
        Duration asked = Duration.ofMillis(Math.max(0, rules.getCrawlDelay()));
        return send(sourceId, asked.compareTo(minDelay) > 0 ? asked : minDelay, request);
    }

    private Result send(String sourceId, Duration delay, Request request) throws InterruptedException {
        Instant last = lastRequests.get(sourceId);
        if (last != null) {
            Duration wait = Duration.between(clock.instant(), last.plus(delay));
            if (wait.isPositive()) {
                sleeper.sleep(wait);
            }
        }
        Instant start = clock.instant();
        try {
            Result result = fetcher.fetch(request);
            measure(sourceId, result, Duration.between(start, clock.instant()));
            return result;
        } finally {
            lastRequests.put(sourceId, clock.instant());
        }
    }

    private void measure(String sourceId, Result result, Duration duration) {
        String outcome = switch (result) {
            case Page page -> {
                DistributionSummary.builder("crawler.download").baseUnit("bytes").tag("source", sourceId)
                        .register(metrics).record(page.body().length);
                yield "ok";
            }
            case NotModified _ -> "not_modified";
            case Failure failure when failure.httpStatus() >= 500 -> "http_5xx";
            case Failure failure when failure.httpStatus() >= 400 -> "http_4xx";
            case Failure _ -> "no_response";
        };
        Timer.builder("crawler.request").tag("source", sourceId).tag("outcome", outcome)
                .serviceLevelObjectives(LATENCIES).register(metrics).record(duration);
    }

    private BaseRobotRules robots(String sourceId, Duration minDelay, Request request) throws InterruptedException {
        URI address = request.uri().resolve("/robots.txt");
        Robots known = robots.get(address.toString());
        if (known != null && clock.instant().isBefore(known.expiresAt())) {
            return known.rules();
        }
        SimpleRobotRulesParser parser = new SimpleRobotRulesParser();
        Result result = send(sourceId, minDelay, new Request(address, null, null, request.allowedDomains()));
        Robots fresh = switch (result) {
            case Page page -> new Robots(parser.parseContent(address.toString(), page.body(), "text/plain", List.of(robotName)),
                    clock.instant().plus(ROBOTS_LIFETIME));
            // No robots.txt means that everything is allowed; a broken server means that nothing is, for now.
            case Failure failure when failure.httpStatus() >= 400 && !failure.retryable() ->
                    new Robots(parser.failedFetch(404), clock.instant().plus(ROBOTS_LIFETIME));
            case Failure _, NotModified _ ->
                    new Robots(parser.failedFetch(503), clock.instant().plus(ROBOTS_FAILURE_LIFETIME));
        };
        robots.put(address.toString(), fresh);
        return fresh.rules();
    }
}
