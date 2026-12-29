package newssearch.search;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.stream.Stream;
import newssearch.common.Times;
import newssearch.common.Urls;
import newssearch.indexer.LuceneArticleIndex;
import newssearch.proto.v1.Article;
import newssearch.search.ArticleSearcher.Hit;
import newssearch.search.ArticleSearcher.Query;
import newssearch.search.ArticleSearcher.Sort;
import newssearch.search.LuceneArticleSearcher.Ranking;

/**
 * Compares rankings on the same articles and judged queries, with the real indexer and searcher. The articles,
 * the grades and the time are fixed, so every run gives the same numbers. Run it with
 * {@code gradlew evaluateRanking}.
 */
final class RankingEvaluation {

    static final int DEPTH = 10;
    /** The time at which the queries are asked. */
    static final Instant NOW = Instant.parse("2026-12-29T12:00:00Z");

    static final String PLAIN = "plain BM25";
    static final String CURRENT = "current (both boosts)";

    record JudgedArticle(String id, String publishedAt, String title, String body) {}

    enum Intent { LATEST, BACKGROUND, SPECIFIC }

    /** @param grades 3: what the user wants, 2: useful, 1: only touches the subject, 0: not relevant */
    record JudgedQuery(String query, String intent, Map<String, Integer> grades) {
        Intent wants() {
            return Intent.valueOf(intent.toUpperCase(Locale.ROOT));
        }
    }

    /** @param ranked article IDs, best first */
    record Outcome(JudgedQuery query, List<String> ranked, double ndcg) {}

    private RankingEvaluation() {}

    /** The two rankings to compare, and each boost alone to show where a difference comes from. */
    static Map<String, Ranking> rankings() {
        Ranking current = Ranking.DEFAULT;
        Map<String, Ranking> rankings = new LinkedHashMap<>();
        rankings.put(PLAIN, new Ranking(1, 0, current.halfLife()));
        rankings.put("title boost only", new Ranking(current.titleWeight(), 0, current.halfLife()));
        rankings.put("recency boost only", new Ranking(1, current.recencyWeight(), current.halfLife()));
        rankings.put(CURRENT, current);
        return rankings;
    }

    static List<JudgedArticle> articles() throws IOException {
        return read("articles.jsonl", JudgedArticle.class);
    }

    static List<JudgedQuery> queries() throws IOException {
        return read("queries.jsonl", JudgedQuery.class);
    }

    private static <T> List<T> read(String file, Class<T> type) throws IOException {
        ObjectMapper mapper = new ObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        List<T> result = new ArrayList<>();
        try (InputStream in = RankingEvaluation.class.getResourceAsStream("/ranking/" + file);
                BufferedReader lines = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            for (String line = lines.readLine(); line != null; line = lines.readLine()) {
                result.add(mapper.readValue(line, type));
            }
        }
        return result;
    }

    static void index(Path folder) throws IOException {
        try (LuceneArticleIndex index = new LuceneArticleIndex(folder, "evaluation")) {
            // Lucene breaks ties by position in the index. Hashes make that independent of topic, age and grade.
            for (JudgedArticle article : articles().stream().sorted(Comparator.comparing(a -> Urls.sha256(a.id()))).toList()) {
                index.upsert(Article.newBuilder().setDocId(article.id()).setUrl("https://news.example/" + article.id())
                        .setSourceId("evaluation").setTitle(article.title()).setBody(article.body())
                        .setPublishedAt(Times.toProto(Instant.parse(article.publishedAt()))).setContentHash(article.id()).build());
            }
            index.commit(Map.of());
        }
    }

    static List<Outcome> evaluate(Path index, Ranking ranking) throws Exception {
        List<Outcome> outcomes = new ArrayList<>();
        try (LuceneArticleSearcher searcher = new LuceneArticleSearcher(index, ranking, Clock.fixed(NOW, ZoneOffset.UTC))) {
            for (JudgedQuery query : queries()) {
                List<String> ranked = searcher.search(new Query(query.query(), null, null, null, Sort.RELEVANCE, 0, DEPTH))
                        .hits().stream().map(Hit::id).toList();
                outcomes.add(new Outcome(query, ranked, Ndcg.at(DEPTH, ranked, query.grades())));
            }
        }
        return outcomes;
    }

    static double mean(List<Outcome> outcomes, Predicate<Outcome> filter) {
        return outcomes.stream().filter(filter).mapToDouble(Outcome::ndcg).average().orElseThrow();
    }

    static String report(Map<String, List<Outcome>> results) {
        StringBuilder text = new StringBuilder();
        List<Outcome> plain = results.get(PLAIN);
        text.append(line("%nMean nDCG@%d over %d queries%n%n%-24s%8s%12s%12s%12s%n", DEPTH, plain.size(), "",
                "all", "latest", "background", "specific"));
        results.forEach((name, outcomes) -> {
            text.append(line("%-24s%8.3f", name, mean(outcomes, _ -> true)));
            Stream.of(Intent.values()).forEach(intent ->
                    text.append(line("%12.3f", mean(outcomes, outcome -> outcome.query().wants() == intent))));
            text.append(line("%n"));
        });

        List<Outcome> current = results.get(CURRENT);
        text.append(line("%n%-36s%-12s%8s%9s%9s   %s%n", "query", "intent", "plain", "current", "change", "current top 3"));
        int better = 0;
        int worse = 0;
        for (int i = 0; i < plain.size(); i++) {
            Outcome now = current.get(i);
            double change = now.ndcg() - plain.get(i).ndcg();
            boolean same = Math.abs(change) < 1e-9;
            better += !same && change > 0 ? 1 : 0;
            worse += !same && change < 0 ? 1 : 0;
            text.append(line("%-36s%-12s%8.3f%9.3f%9s   %s%n", now.query().query(), now.query().intent(), plain.get(i).ndcg(),
                    now.ndcg(), same ? "" : line("%+.3f", change),
                    String.join(" ", now.ranked().subList(0, Math.min(3, now.ranked().size())))));
        }
        return text.append(line("%nCurrent against plain BM25: %d better, %d worse, %d the same%n", better, worse,
                plain.size() - better - worse)).toString();
    }

    private static String line(String format, Object... values) {
        return String.format(Locale.ROOT, format, values);
    }

    static Map<String, List<Outcome>> run(Path folder) throws Exception {
        index(folder);
        Map<String, List<Outcome>> results = new LinkedHashMap<>();
        for (Map.Entry<String, Ranking> ranking : rankings().entrySet()) {
            results.put(ranking.getKey(), evaluate(folder, ranking.getValue()));
        }
        requireGrades(results.values());
        return results;
    }

    /** An article without a grade would silently count as irrelevant, so the numbers would be wrong. */
    static void requireGrades(Collection<List<Outcome>> results) {
        Map<String, Set<String>> missing = new LinkedHashMap<>();
        results.stream().flatMap(List::stream).forEach(outcome -> outcome.ranked().stream()
                .filter(id -> !outcome.query().grades().containsKey(id))
                .forEach(id -> missing.computeIfAbsent(outcome.query().query(), _ -> new TreeSet<>()).add(id)));
        if (!missing.isEmpty()) {
            StringBuilder message = new StringBuilder("Top " + DEPTH + " results without a grade in queries.jsonl:");
            missing.forEach((query, ids) -> message.append("\n  \"").append(query).append("\": ").append(String.join(", ", ids)));
            throw new MissingGradesException(message.toString());
        }
    }

    static final class MissingGradesException extends RuntimeException {
        MissingGradesException(String message) {
            super(message);
        }
    }

    static void main(String[] args) throws Exception {
        Path folder = Files.createTempDirectory("ranking");
        boolean failed = false;
        try {
            System.out.print(report(run(folder)));
        } catch (MissingGradesException e) {
            System.err.println("ERROR: " + e.getMessage());
            failed = true;
        } finally {
            try (Stream<Path> files = Files.walk(folder)) {
                for (Path file : files.sorted(Comparator.reverseOrder()).toList()) {
                    Files.delete(file);
                }
            }
        }
        if (failed) {
            System.exit(1); // only now, because it would skip the clean-up
        }
    }
}
