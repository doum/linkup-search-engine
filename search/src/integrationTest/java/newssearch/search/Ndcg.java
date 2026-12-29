package newssearch.search;

import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/**
 * Normalized discounted cumulative gain: how close a ranking comes to the best possible one, from 0 to 1.
 * A result with grade g at rank r contributes (2^g - 1) / log2(r + 1).
 */
final class Ndcg {

    private Ndcg() {}

    /** @param grades of all judged articles, so relevant ones that were not found lower the value */
    static double at(int depth, List<String> ranked, Map<String, Integer> grades) {
        double best = dcg(depth, grades.values().stream().sorted(Comparator.reverseOrder()).toList());
        if (best == 0) {
            throw new IllegalArgumentException("Nothing is relevant");
        }
        return dcg(depth, ranked.stream().map(id -> grades.getOrDefault(id, 0)).toList()) / best;
    }

    private static double dcg(int depth, Collection<Integer> grades) {
        double sum = 0;
        int rank = 1;
        for (int grade : grades) {
            if (rank > depth) {
                break;
            }
            sum += (Math.pow(2, grade) - 1) / (Math.log(rank + 1) / Math.log(2));
            rank++;
        }
        return sum;
    }
}
