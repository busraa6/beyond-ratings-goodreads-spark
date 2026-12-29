"""The bounded scoring must return exactly the same lists as scoring every book (brute force)."""
import sys
import unittest
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from topk import bounded_top_unseen


class LocalRDD:
    """The few RDD / DataFrame / SparkContext calls that bounded_top_unseen uses, on plain Python lists."""
    def __init__(self, rows):
        self.rows, self.rdd = rows, self

    def select(self, *_):
        return self

    def mapPartitions(self, f):
        return LocalRDD(list(f(iter(self.rows))))

    def collect(self):
        return self.rows


class LocalSpark:
    applicationId = "local-test"

    class Counter:
        value = 0

        def add(self, x):
            self.value += x

    def __init__(self):
        self.sparkContext = self

    def addPyFile(self, _):
        pass

    def broadcast(self, value):
        return type("Broadcast", (), {"value": value})()

    def accumulator(self, _):
        return self.Counter()

    def createDataFrame(self, rdd, _):
        return rdd


def brute_force(user, books, shelf, k):
    scores = books.astype(np.float32) @ user.astype(np.float32)
    order = np.lexsort((np.arange(len(books)), -scores))
    return [int(b) for b in order if b not in shelf][:k]


class BoundedTopK(unittest.TestCase):
    def compare(self, seed, norm_spread, popular_share=0.1, k=10, n_users=60, n_books=800, rank=8):
        rng = np.random.default_rng(seed)
        books = rng.normal(size=(n_books, rank)) * np.exp(norm_spread * rng.normal(size=(n_books, 1)))
        users = rng.normal(size=(n_users, rank))
        popular = rng.choice(n_books, int(popular_share * n_books), replace=False)
        shelves = [set(rng.choice(n_books, rng.integers(0, 60), replace=False).tolist()) for _ in range(n_users)]
        out, _, _, stats = bounded_top_unseen(
            LocalSpark(), LocalRDD([(i, b.tolist()) for i, b in enumerate(books)]),
            LocalRDD([(int(b),) for b in popular]),
            LocalRDD([(i, u.tolist(), list(s)) for i, (u, s) in enumerate(zip(users, shelves))]), k)
        got = {i: [] for i in range(n_users)}
        for user, book, rank_ in sorted(out.collect(), key=lambda r: (r[0], r[2])):
            got[user].append(book)
        for i in range(n_users):
            self.assertEqual(got[i], brute_force(users[i], books, shelves[i], k), f"user {i}")
        return stats()

    def test_same_lists_as_brute_force(self):
        for seed in range(10):
            for spread in (0.0, 0.5, 1.5):
                self.compare(seed, spread)

    def test_popular_list_changes_the_work_but_not_the_result(self):
        for share in (0.0, 0.01, 0.5, 1.0):
            self.compare(1, 1.0, popular_share=share)

    def test_bound_skips_books(self):
        stats = self.compare(3, 1.0, popular_share=0.3)
        self.assertLess(stats["fallback_rare_per_user"], 0.9 * stats["rare_books"])


if __name__ == "__main__":
    unittest.main()
