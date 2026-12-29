"""Exact top-K by inner product without a shuffle (the "broadcast" scoring of 10_fast_scoring.py).

The book factors (#books x rank floats, e.g. 2.3M x 32 = 300 MB) are broadcast once to every worker; each worker
scores its users with numpy matrix products (BLAS) and keeps the top candidates with argpartition.

Uses plain RDD pickling instead of Arrow (toPandas / mapInPandas): Spark 3.5's Arrow needs Java <= 17 and Kaggle
ships Java 21, where it fails with "DirectByteBuffer.<init>(long, int) not available".
"""
import itertools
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


def bounded_top_unseen(spark, items, popular_ids, users, k=10, batch_mb=256):
    """Exact top-k books per user that are NOT on the user's shelf, scoring mostly the popular books.

    users: (user_id, f, shelf) where shelf is the array of book_ids already on the user's training shelf.
    1. Every user is scored against the popular books (popular_ids: DataFrame with book_id); shelf books are
       skipped; s_k is the user's k-th best remaining score.
    2. A rare book v can only beat s_k if u.v > s_k, and u.v <= |u| |v| (Cauchy-Schwarz). The rare books are sorted
       by norm (longest first), so the ones that can still enter are a prefix: only that prefix is scored, and only
       for that user. Users whose taste the popular list already covers score no rare book at all.
    The result is the exact top k unseen books over the whole catalog (ties aside). The shelf filter happens here,
    in the worker, instead of in a join with the training data.
    Returns (DataFrame user_id, book_id, rank; broadcast; number of books; stats() with the fallback counts).
    """
    sc = spark.sparkContext
    if sc.applicationId not in _shipped:
        sc.addPyFile(os.path.abspath(__file__))
        _shipped.add(sc.applicationId)
    blocks = items.select("id", "features").rdd.mapPartitions(partition_to_numpy).collect()
    ids = np.concatenate([b[0] for b in blocks])
    mat = np.concatenate([b[1] for b in blocks])
    del blocks
    pop = np.asarray(sorted(r[0] for r in popular_ids.select("book_id").collect()), dtype=np.int32)
    is_pop = np.isin(ids, pop)
    p_ids, p_mat = ids[is_pop], mat[is_pop]
    o_norm = np.linalg.norm(mat[~is_pop], axis=1)
    order = np.argsort(-o_norm, kind="stable")
    o_ids, o_mat, o_norm = ids[~is_pop][order], mat[~is_pop][order], o_norm[order]
    # book_id -> column in p_mat / row in o_mat (-1 if not there), to skip shelf books
    size = int(max(ids.max(), 0)) + 1
    p_pos = np.full(size, -1, dtype=np.int32)
    p_pos[p_ids] = np.arange(len(p_ids), dtype=np.int32)
    o_pos = np.full(size, -1, dtype=np.int32)
    o_pos[o_ids] = np.arange(len(o_ids), dtype=np.int32)
    del ids, mat
    bc = sc.broadcast((p_ids, p_mat, o_ids, o_mat, o_norm, p_pos, o_pos))
    n_users_acc, fb_users_acc, fb_dots_acc = sc.accumulator(0), sc.accumulator(0), sc.accumulator(0)
    budget = batch_mb * 1e6 / 4                                 # floats in one score matrix

    def positions(shelves, pos):
        """(row, column) of every shelf book that is in the given book set."""
        lens = [len(x) for x in shelves]
        rows = np.repeat(np.arange(len(shelves)), lens)
        books = np.concatenate(shelves) if sum(lens) else np.zeros(0, dtype=np.int64)
        ok = (books >= 0) & (books < len(pos))
        rows, col = rows[ok], pos[books[ok]]
        keep = col >= 0
        return rows[keep], col[keep]

    def best_k(vals, book_ids):
        """Top k per row, ordered by score desc then book_id asc (as top_k_excluding_seen orders them)."""
        kk = min(k, vals.shape[1])
        part = np.argpartition(-vals, kk - 1, axis=1)[:, :kk]
        v = np.take_along_axis(vals, part, axis=1)
        b = np.take_along_axis(book_ids, part, axis=1)
        o = np.lexsort((b, -v), axis=1)
        return np.take_along_axis(v, o, axis=1), np.take_along_axis(b, o, axis=1)

    def score(rows):
        p_ids_, p_mat_, o_ids_, o_mat_, o_norm_, p_pos_, o_pos_ = bc.value
        neg_norm = -o_norm_                                     # ascending, for searchsorted
        batch = max(1, int(budget / max(len(p_ids_), 1)))
        rows = iter(rows)
        while True:
            chunk = list(itertools.islice(rows, batch))        # stream: one batch of users (and shelves) at a time
            if not chunk:
                break
            idb = np.asarray([r[0] for r in chunk], dtype=np.int64)
            ub = np.asarray([r[1] for r in chunk], dtype=np.float32)
            shelves = [np.asarray(r[2] or [], dtype=np.int64) for r in chunk]
            sc_ = ub @ p_mat_.T
            r_, c_ = positions(shelves, p_pos_)
            sc_[r_, c_] = -np.inf                               # books already on the shelf
            vals, bids = best_k(sc_, np.broadcast_to(p_ids_, sc_.shape))
            if vals.shape[1] < k:                               # fewer popular books than k
                pad = k - vals.shape[1]
                vals = np.concatenate([vals, np.full((len(idb), pad), -np.inf, np.float32)], axis=1)
                bids = np.concatenate([bids, np.full((len(idb), pad), -1, bids.dtype)], axis=1)
            s_k = vals[:, k - 1]
            un = np.linalg.norm(ub, axis=1)
            with np.errstate(divide="ignore", invalid="ignore"):
                t = np.where(un > 0, s_k / un, np.inf)          # -inf if fewer than k unseen popular books
            kk = np.searchsorted(neg_norm, -t, side="left")    # rare books with norm > t
            n_users_acc.add(len(idb))
            need = np.nonzero(kk > 0)[0]
            if len(need):
                fb_users_acc.add(int(len(need)))
                fb_dots_acc.add(int(kk[need].sum()))
                need = need[np.argsort(kk[need], kind="stable")]  # similar prefix lengths together
                ks = kk[need].astype(np.int64)
                i = 0
                while i < len(need):
                    rest = ks[i:]                               # ascending: the last row of a group is its max
                    over = np.nonzero(np.arange(1, len(rest) + 1) * rest > budget)[0]
                    n = max(1, int(over[0]) if len(over) else len(rest))
                    grp, kmax = need[i:i + n], int(ks[i + n - 1])
                    s2 = ub[grp] @ o_mat_[:kmax].T
                    r2, c2 = positions([shelves[g] for g in grp], o_pos_)
                    m2 = c2 < kmax
                    s2[r2[m2], c2[m2]] = -np.inf
                    allv = np.concatenate([vals[grp], s2], axis=1)
                    alli = np.concatenate([bids[grp], np.broadcast_to(o_ids_[:kmax], s2.shape).astype(bids.dtype)],
                                          axis=1)
                    vals[grp], bids[grp] = best_k(allv, alli)
                    i += n
            for j in range(len(idb)):
                for r in range(k):
                    if bids[j, r] >= 0 and np.isfinite(vals[j, r]):
                        yield int(idb[j]), int(bids[j, r]), r + 1

    rdd = users.select("user_id", "f", "shelf").rdd.mapPartitions(score)
    out = spark.createDataFrame(rdd, "user_id int, book_id int, rank int")

    def stats():
        n = max(n_users_acc.value, 1)
        return {"fallback_users": fb_users_acc.value, "fallback_user_share": round(fb_users_acc.value / n, 5),
                "fallback_rare_scored": fb_dots_acc.value,
                "fallback_rare_per_user": round(fb_dots_acc.value / n, 1), "rare_books": int(len(o_ids))}

    return out, bc, int(len(p_ids) + len(o_ids)), stats
