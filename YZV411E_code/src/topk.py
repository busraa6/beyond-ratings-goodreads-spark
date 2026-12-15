"""Exact top-K by inner product without a shuffle (the "broadcast" scoring of 10_fast_scoring.py).

The book factors (#books x rank floats, e.g. 2.3M x 32 = 300 MB) are broadcast once to every worker; each worker
scores its users with numpy matrix products (BLAS) and keeps the top candidates with argpartition.

Uses plain RDD pickling instead of Arrow (toPandas / mapInPandas): Spark 3.5's Arrow needs Java <= 17 and Kaggle
ships Java 21, where it fails with "DirectByteBuffer.<init>(long, int) not available".
"""
import os

import numpy as np

_shipped = set()


def partition_to_numpy(rows):
    """One (ids, matrix) pair per partition, so the driver receives a few numpy blocks, not millions of rows."""
    ids, vecs = [], []
    for r in rows:
        ids.append(r[0])
        vecs.append(r[1])
    if ids:
        yield np.asarray(ids, dtype=np.int32), np.asarray(vecs, dtype=np.float32)


def broadcast_topk(spark, items, users, candidates, batch_mb=256):
    """items: (id, features) book factors; users: (user_id, f) user factors.
    Returns (DataFrame user_id, book_id, score with `candidates` rows per user, the broadcast, number of books).
    Call .destroy() on the broadcast when the result is no longer needed."""
    sc = spark.sparkContext
    if sc.applicationId not in _shipped:  # Python workers unpickle partition_to_numpy from this module
        sc.addPyFile(os.path.abspath(__file__))
        _shipped.add(sc.applicationId)
    blocks = items.select("id", "features").rdd.mapPartitions(partition_to_numpy).collect()
    ids = np.concatenate([b[0] for b in blocks])
    mat = np.concatenate([b[1] for b in blocks])               # (#books, rank) float32
    del blocks
    bc = sc.broadcast((ids, mat))
    c = min(candidates, len(ids))
    batch = max(1, int(batch_mb * 1e6 / (4 * len(ids))))      # users per matrix product

    def score(rows):
        b_ids, b_mat = bc.value
        for uid, u in partition_to_numpy(rows):
            for s in range(0, len(uid), batch):
                sc_ = u[s:s + batch] @ b_mat.T                          # (batch, #books) via BLAS
                top = np.argpartition(-sc_, c - 1, axis=1)[:, :c]       # unordered top c per user
                vals = np.take_along_axis(sc_, top, axis=1)
                yield from zip(np.repeat(uid[s:s + batch], c).tolist(), b_ids[top].ravel().tolist(),
                               vals.ravel().tolist())

    rdd = users.select("user_id", "f").rdd.mapPartitions(score)
    return spark.createDataFrame(rdd, "user_id int, book_id int, score float"), bc, len(ids)
