package newssearch.search;

import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import newssearch.search.ArticleSearcher.Hit;
import newssearch.search.ArticleSearcher.Results;

/** How many queries were executed, how long they took and how well the results matched. */
final class SearchMetrics {

    enum Outcome { RESULTS, NO_RESULTS, INVALID, UNAVAILABLE, ERROR }

    private static final Duration[] LATENCIES = List.of(1, 2, 5, 10, 25, 50, 100, 200, 500, 1000, 2500, 5000).stream()
            .map(Duration::ofMillis).toArray(Duration[]::new);
    private static final double[] SCORES = {0.5, 1, 2, 3, 4, 5, 7.5, 10, 15, 20, 30, 50};

    private final MeterRegistry registry;
    private final DistributionSummary topScore;
    private final DistributionSummary score;

    SearchMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.topScore = scores("search.top.score", "Score of the best result of a query");
        this.score = scores("search.result.score", "Score of every returned result");
        for (Outcome outcome : Outcome.values()) {
            timer(outcome); // so that a dashboard shows 0 instead of nothing
        }
    }

    private DistributionSummary scores(String name, String description) {
        return DistributionSummary.builder(name).description(description).serviceLevelObjectives(SCORES).register(registry);
    }

    private Timer timer(Outcome outcome) {
        return Timer.builder("search.duration").tag("outcome", outcome.name().toLowerCase(Locale.ROOT))
                .serviceLevelObjectives(LATENCIES).register(registry);
    }

    void finished(Outcome outcome, long nanos) {
        timer(outcome).record(Duration.ofNanos(nanos));
    }

    /** @param best whether these are the best results: not a later page, and not sorted by date */
    void scored(Results results, boolean best) {
        for (Hit hit : results.hits()) {
            score.record(hit.score());
        }
        if (best && !results.hits().isEmpty()) {
            topScore.record(results.hits().getFirst().score());
        }
    }
}
