import sys
import unittest
from pathlib import Path

import numpy as np
from scipy import sparse

root = Path(__file__).parent
sys.path.insert(0, str(root / "src" if (root / "src").is_dir() else root.parent / "src"))
from rp3b_core import transitions, similarity, recommend, rank_metrics


class GraphTests(unittest.TestCase):
    def test_block_similarity_matches_dense_formula(self):
        adjacency = np.array([[1, 1, 0, 0], [0, 1, 1, 0], [1, 0, 1, 0], [0, 0, 0, 0]], np.float32)
        for alpha in (0.5, 1.0):
            for beta in (0, 0.3, 0.6):
                pui, piu, degrees = transitions(adjacency, alpha)
                penalty = np.zeros(4)
                penalty[degrees > 0] = degrees[degrees > 0] ** (-beta)
                expected = (piu.toarray() @ pui.toarray()) * penalty
                np.fill_diagonal(expected, 0)
                actual = similarity(pui, piu, degrees, beta, neighbours=4, block_rows=2)
                np.testing.assert_allclose(actual.toarray(), expected, atol=1e-7)

    def test_single_neighbour_pruning_is_deterministic(self):
        pui, piu, degrees = transitions(np.ones((2, 4), np.float32))
        result = similarity(pui, piu, degrees, beta=0, neighbours=1, block_rows=1)
        self.assertEqual(result[0].indices.tolist(), [1])
        self.assertEqual(result[2].indices.tolist(), [0])
        self.assertTrue((np.diff(result.indptr) <= 1).all())

    def test_seen_books_removed_even_when_not_in_truncated_profile(self):
        weights = sparse.csr_matrix([[0, 3, 2], [0, 0, 0], [0, 0, 0]], dtype=np.float32)
        raw, filled = recommend(sparse.csr_matrix([[1, 0, 0]]), weights, [10, 20, 30],
                                [10, 20], [20, 40, 30, 50], k=3)
        self.assertEqual(raw, [30])
        self.assertEqual(filled, [30, 40, 50])

    def test_empty_graph_user_uses_explicit_fallback(self):
        raw, filled = recommend(sparse.csr_matrix((1, 3)), sparse.csr_matrix((3, 3)),
                                [1, 2, 3], [1], [1, 3, 2])
        self.assertEqual(raw, [])
        self.assertEqual(filled, [3, 2])

    def test_duplicate_edges_are_binary(self):
        graph = sparse.coo_matrix(([1, 1, 1], ([0, 0, 0], [0, 0, 1])), shape=(2, 3))
        pui, _, degrees = transitions(graph)
        np.testing.assert_allclose(pui.toarray()[0], [0.5, 0.5, 0])
        np.testing.assert_array_equal(degrees, [1, 1, 0])

    def test_metrics_zero_hit_users_and_ranks(self):
        self.assertEqual(rank_metrics([1, 2, 3], [99]), (0, 0))
        self.assertEqual(rank_metrics([1, 2, 3], [2, 3]), (1, (0.5 + 2 / 3) / 2))


if __name__ == "__main__":
    unittest.main()
