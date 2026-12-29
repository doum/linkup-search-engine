package newssearch.search;

import io.javalin.config.RoutesConfig;
import io.javalin.http.Context;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Map;
import newssearch.common.Json;
import newssearch.search.ArticleSearcher.Hit;
import newssearch.search.ArticleSearcher.IndexUnavailableException;
import newssearch.search.ArticleSearcher.Query;
import newssearch.search.ArticleSearcher.Results;
import newssearch.search.ArticleSearcher.Sort;
import newssearch.search.SearchMetrics.Outcome;

/** GET /api/v1/search: checks the parameters, asks the searcher, formats the answer. */
public final class SearchApi {

    private static final int MAX_QUERY_LENGTH = 256;
    private static final int MAX_SIZE = 50;
    private static final int MAX_DEPTH = 1000;

    private final ArticleSearcher searcher;
    private final SearchMetrics metrics;

    public SearchApi(ArticleSearcher searcher, MeterRegistry metrics) {
        this.searcher = searcher;
        this.metrics = new SearchMetrics(metrics);
    }

    public void register(RoutesConfig routes) {
        routes.get("/api/v1/search", this::search);
    }

    private record Response(
            String query, long total, boolean totalIsExact, long tookMs, List<Result> results) {}

    private record Result(
            String id, String title, String url, String source, String publishedAt, String snippet, float score) {
        static Result of(Hit hit) {
            return new Result(hit.id(), hit.title(), hit.url(), hit.source(), hit.publishedAt().toString(),
                    hit.snippet(), hit.score());
        }
    }

    private static final class InvalidParameter extends Exception {
        InvalidParameter(String message) {
            super(message);
        }
    }

    private void search(Context ctx) throws Exception {
        long start = System.nanoTime();
        Outcome outcome = Outcome.ERROR;
        try {
            Query query = parse(ctx);
            Results results = searcher.search(query);
            outcome = results.total() > 0 ? Outcome.RESULTS : Outcome.NO_RESULTS;
            metrics.scored(results, query.sort() == Sort.RELEVANCE && query.offset() == 0);
            Json.respond(ctx, 200, new Response(query.text(), results.total(), results.totalIsExact(),
                    (System.nanoTime() - start) / 1_000_000, results.hits().stream().map(Result::of).toList()));
        } catch (InvalidParameter e) {
            outcome = Outcome.INVALID;
            Json.respond(ctx, 400, Map.of("error", e.getMessage()));
        } catch (IndexUnavailableException e) {
            outcome = Outcome.UNAVAILABLE;
            Json.respond(ctx, 503, Map.of("error", "The index is not available yet"));
        } finally {
            metrics.finished(outcome, System.nanoTime() - start);
        }
    }

    private static Query parse(Context ctx) throws InvalidParameter {
        String text = value(ctx, "q");
        if (text == null || text.length() > MAX_QUERY_LENGTH) {
            throw new InvalidParameter("q is required and limited to " + MAX_QUERY_LENGTH + " characters");
        }
        int size = integer(ctx, "size", 10, MAX_SIZE);
        int page = integer(ctx, "page", 1, MAX_DEPTH);
        if (page * size > MAX_DEPTH) {
            throw new InvalidParameter("Only the first " + MAX_DEPTH + " results are available");
        }
        LocalDate from = date(ctx, "from");
        LocalDate to = date(ctx, "to");
        if (from != null && to != null && from.isAfter(to)) {
            throw new InvalidParameter("from must not be after to");
        }
        String sort = value(ctx, "sort");
        return new Query(text, value(ctx, "source"),
                from == null ? null : startOf(from),
                to == null ? null : startOf(to.plusDays(1)), // the "to" day is included
                switch (sort == null ? "relevance" : sort) {
                    case "relevance" -> Sort.RELEVANCE;
                    case "date" -> Sort.DATE;
                    default -> throw new InvalidParameter("sort must be relevance or date");
                },
                (page - 1) * size, size);
    }

    private static String value(Context ctx, String name) {
        String value = ctx.queryParam(name);
        return value == null || value.isBlank() ? null : value.strip();
    }

    private static int integer(Context ctx, String name, int fallback, int max) throws InvalidParameter {
        String value = value(ctx, name);
        if (value == null) {
            return fallback;
        }
        try {
            int number = Integer.parseInt(value);
            if (number >= 1 && number <= max) {
                return number;
            }
        } catch (NumberFormatException e) {
            // reported below
        }
        throw new InvalidParameter(name + " must be a number from 1 to " + max);
    }

    private static LocalDate date(Context ctx, String name) throws InvalidParameter {
        String value = value(ctx, name);
        try {
            // Four-digit years only, so the date always fits in an Instant and in the index.
            return value == null ? null : LocalDate.parse(checkLength(value));
        } catch (DateTimeParseException e) {
            throw new InvalidParameter(name + " must be a date such as 2026-12-31");
        }
    }

    private static String checkLength(String value) {
        if (value.length() != 10) {
            throw new DateTimeParseException("Not yyyy-mm-dd", value, 0);
        }
        return value;
    }

    private static Instant startOf(LocalDate date) {
        return date.atStartOfDay(ZoneOffset.UTC).toInstant();
    }
}
