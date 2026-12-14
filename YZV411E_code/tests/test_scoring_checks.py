"""Small correctness tests for tied scores, seen exclusion and bounded streaming."""
import sys
import unittest
from pathlib import Path

import numpy as np

source = Path(__file__).parent / "src"
if not source.is_dir():
    source = Path(__file__).parent.parent / "src"
sys.path.insert(0, str(source))
from scoring_checks import deterministic_topk, unseen_partition


class ScoringChecks(unittest.TestCase):
    def test_boundary_ties_use_book_id(self):
        ids = np.array([80, 20, 30, 10, 60])
        scores = np.array([2., 1., 1., 1., 0.])
        chosen = deterministic_topk(scores, ids, 3)
        self.assertEqual(ids[chosen].tolist(), [80, 10, 20])

    def test_seen_exclusion_matches_full_sort(self):
        rng = np.random.default_rng(42)
        ids = np.arange(240, dtype=np.int32)
        items = rng.normal(size=(240, 8)).astype(np.float32)
        users = rng.normal(size=(4, 8)).astype(np.float32)
        # More than 200 seen books: directly covers the old fixed-shortlist limitation.
        seen = {0: list(range(235)), 1: list(range(240)), 2: [0, 5, 999]}
        results = list(unseen_partition(enumerate(users), ids, items, seen, batch_users=1))
        for uid, user in enumerate(users):
            scores = user[None, :] @ items.T
            expected = sorted((int(book) for book in ids if book not in seen.get(uid, [])),
                              key=lambda book: (-float(scores[0, book]), book))[:10]
            found = [book for u, book, _, _ in results if u == uid]
            self.assertEqual(found, expected)

    def test_catalog_smaller_than_k(self):
        found = list(unseen_partition([(7, [1., 0.])], [2, 4, 6],
                                     [[1., 0.], [1., 1.], [1., 2.]], {7: [2]}))
        self.assertEqual([r[1] for r in found], [4, 6])

    def test_streams_before_consuming_all_users(self):
        consumed = []
        def users():
            for uid in range(20):
                consumed.append(uid)
                yield uid, [1.]
        output = unseen_partition(users(), [1, 2], [[1.], [2.]], {}, batch_users=2)
        next(output)
        self.assertEqual(consumed, [0, 1])

    def test_invalid_factors_fail(self):
        with self.assertRaises(ValueError):
            list(unseen_partition([(1, [float("nan")])], [1], [[1.]], {}))


if __name__ == "__main__":
    unittest.main()
