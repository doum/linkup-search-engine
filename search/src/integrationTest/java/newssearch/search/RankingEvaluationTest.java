package newssearch.search;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.offset;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import newssearch.index.IndexSchema;
import newssearch.search.ArticleSearcher.Hit;
import newssearch.search.ArticleSearcher.Query;
import newssearch.search.ArticleSearcher.Sort;
import newssearch.search.RankingEvaluation.JudgedArticle;
import newssearch.search.RankingEvaluation.JudgedQuery;
import newssearch.search.RankingEvaluation.Outcome;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.queryparser.simple.SimpleQueryParser;
import org.apache.lucene.search.BooleanClause.Occur;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.similarities.BM25Similarity;
import org.apache.lucene.store.FSDirectory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Checks that the comparison can be trusted. Which ranking wins is a result, not a test. */
class RankingEvaluationTest {

    @TempDir Path folder;

    @Test
    void computesNdcg() {
        Map<String, Integer> grades = Map.of("a", 3, "b", 2, "c", 0);

        assertThat(Ndcg.at(10, List.of("a", "b", "c"), grades)).isEqualTo(1);
        // (3 + 7 / log2(3)) / (7 + 3 / log2(3))
        assertThat(Ndcg.at(10, List.of("b", "a"), grades)).isCloseTo(0.8340, offset(0.0001));
        assertThat(Ndcg.at(10, List.of("a"), grades)).isCloseTo(0.7872, offset(0.0001)); // b is missing
        assertThat(Ndcg.at(1, List.of("b", "a"), grades)).isCloseTo(3 / 7.0, offset(0.0001));
        assertThat(Ndcg.at(10, List.of(), grades)).isZero();
    }

    @Test
    void judgmentsAreComplete() throws Exception {
        Set<String> ids = new HashSet<>();
        for (JudgedArticle article : RankingEvaluation.articles()) {
            assertThat(ids.add(article.id())).as(article.id()).isTrue();
        }
        for (JudgedQuery query : RankingEvaluation.queries()) {
            assertThat(ids).as(query.query()).containsAll(query.grades().keySet());
            assertThat(query.grades().values()).as(query.query()).contains(3).allMatch(grade -> grade >= 0 && grade <= 3);
        }
        assertThatCode(() -> RankingEvaluation.run(folder)).doesNotThrowAnyException(); // every result has a grade
    }

    @Test
    void namesTheQueriesAndArticlesWithoutAGrade() {
        JudgedQuery complete = new JudgedQuery("fine", "latest", Map.of("a", 3, "b", 0));
        JudgedQuery incomplete = new JudgedQuery("kessim flood", "latest", Map.of("a", 3));
        List<Outcome> one = List.of(new Outcome(complete, List.of("a", "b"), 1), new Outcome(incomplete, List.of("x", "a"), 1));
        List<Outcome> other = List.of(new Outcome(incomplete, List.of("a", "c", "x"), 1));

        assertThatThrownBy(() -> RankingEvaluation.requireGrades(List.of(one, other)))
                .isInstanceOf(RankingEvaluation.MissingGradesException.class)
                .hasMessage("Top 10 results without a grade in queries.jsonl:\n  \"kessim flood\": c, x");
    }

    @Test
    void theBaselineIsPlainBm25() throws Exception {
        RankingEvaluation.index(folder);
        try (LuceneArticleSearcher searcher = new LuceneArticleSearcher(folder,
                        RankingEvaluation.rankings().get(RankingEvaluation.PLAIN), java.time.Clock.systemUTC());
                FSDirectory directory = FSDirectory.open(folder);
                DirectoryReader reader = DirectoryReader.open(directory)) {
            IndexSearcher lucene = new IndexSearcher(reader);
            lucene.setSimilarity(new BM25Similarity());
            SimpleQueryParser parser = new SimpleQueryParser(IndexSchema.analyzer(),
                    Map.of(IndexSchema.TITLE, 1f, IndexSchema.BODY, 1f));
            parser.setDefaultOperator(Occur.MUST);
            ScoreDoc[] expected = lucene.search(parser.parse("malaria vaccine"), 10).scoreDocs;

            List<Hit> hits = searcher.search(new Query("malaria vaccine", null, null, null, Sort.RELEVANCE, 0, 10)).hits();

            assertThat(hits).hasSameSizeAs(expected).hasSizeGreaterThan(3);
            for (int i = 0; i < expected.length; i++) {
                assertThat(hits.get(i).score()).isCloseTo(expected[i].score, offset(0.0001f));
            }
        }
    }

    @Test
    void everyRunGivesTheSameReport(@TempDir Path other) throws Exception {
        Map<String, List<Outcome>> first = RankingEvaluation.run(folder);
        Map<String, List<Outcome>> second = RankingEvaluation.run(other);

        assertThat(second).isEqualTo(first);
        assertThat(RankingEvaluation.report(second)).isEqualTo(RankingEvaluation.report(first));
    }
}
