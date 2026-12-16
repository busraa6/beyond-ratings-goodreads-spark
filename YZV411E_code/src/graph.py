"""RP3beta graph recommender that scales to the full data (used by 14_graph.py and 11_analysis.py --graph).

Same model as Gonca's src/rp3b_core.py + src/13_graph_rp3b.py (her 10% pilot), with three changes:

1. Scoring and the shelf filter run in the Spark workers (like topk.py): the book-book matrix S is broadcast, each
   worker builds its users' rows and keeps the top 10. Her version collected every user's shelf and targets to the
   driver as Python sets, which does not fit in memory for 291k users with 224M shelf rows.
2. start="all" (optional): the walk may start from any of the user's last H books, not only from the popular ones:
   user -> any recent book -> its readers -> popular book. With start="popular" (her version) a user whose recent
   books are all outside the popular list has no graph signal and gets popularity only.
3. decay (optional): the user's recent books are weighted 0.5 ** (r / decay) by recency rank r = 0, 1, ...,
   so the latest books count more.

Model (a three-step walk, Christoffel et al. 2015; Paudel et al. 2016):
    first step   user -> source book  (1 / deg_u) ** alpha * decay(r)     deg_u = user's number of source books
    second step  source book -> user  (1 / deg_b) ** alpha               deg_b = readers of the source book
    third step   user -> target book  (1 / deg_u) ** alpha               (target = popular catalog book)
    S[b, j] = sum over users of step2 * step3, times target_degree[j] ** -beta, own book removed, top `neighbours`
    score(u, j) = sum over the user's source books b of step1[u, b] * S[b, j]
With start="popular" and decay=0 this is exactly her model (same normalisation, pruning and tie order).
"""
import itertools
import os

import numpy as np
from scipy import sparse
from pyspark.sql import Window, functions as F

_shipped = set()


def ship(spark):
    sc = spark.sparkContext
    if sc.applicationId not in _shipped:
        sc.addPyFile(os.path.abspath(__file__))
        _shipped.add(sc.applicationId)


def popular_books(train, cutoff, n, window_days=62):
    """Book ids ordered by additions in the window before the cutoff (most first, then smaller id)."""
    recent = (train.filter((F.col("date_added") < cutoff) & (F.col("date_added") >= F.date_sub(F.lit(cutoff), window_days)))
                   .groupBy("book_id").agg(F.count("*").alias("n")))
    return [r.book_id for r in recent.orderBy(F.col("n").desc(), "book_id").limit(n).collect()]


def recent_history(train, cutoff, history):
    """(user_id, book_id, r): each user's last `history` distinct books before the cutoff, r = 0 for the latest."""
    latest = (train.filter(F.col("date_added") < cutoff)
                   .groupBy("user_id", "book_id").agg(F.max("date_added").alias("last_added")))
    w = Window.partitionBy("user_id").orderBy(F.col("last_added").desc(), "book_id")
    return (latest.withColumn("r", F.row_number().over(w) - 1).filter(F.col("r") < history)
                  .select("user_id", "book_id", "r"))


def _edge_blocks(rows):
    u, b = [], []
    for row in rows:
        u.append(row[0])
        b.append(row[1])
    if u:
        yield np.asarray(u, dtype=np.int32), np.asarray(b, dtype=np.int32)


def build_similarity(spark, hist, catalog_ids, alpha, beta, neighbours=100, start="popular", block_rows=64):
    """Book-book matrix S (source books x catalog books), built on the driver with scipy.

    hist: (user_id, book_id, r) from recent_history, for ALL users (more readers = better co-occurrence).
    Returns dict(S=csr float32, src_ids=int array (row book ids), cat_ids=int array sorted, stats).
    """
    ship(spark)                       # workers unpickle _edge_blocks from this module
    cat_ids = np.asarray(sorted(catalog_ids), dtype=np.int64)
    edges = hist.select("user_id", "book_id")
    blocks = edges.rdd.mapPartitions(_edge_blocks).collect()
    users = np.concatenate([b[0] for b in blocks])
    books = np.concatenate([b[1] for b in blocks])
    del blocks
    in_cat = np.isin(books, cat_ids)
    if start == "popular":
        users, books, in_cat = users[in_cat], books[in_cat], in_cat[in_cat]
    elif start != "all":
        raise ValueError("start must be 'popular' or 'all'")
    u_ids, u_idx = np.unique(users, return_inverse=True)
    src_ids, s_idx = np.unique(books, return_inverse=True)
    n_u, n_s, n_c = len(u_ids), len(src_ids), len(cat_ids)
    a_src = sparse.csr_matrix((np.ones(len(u_idx), np.float32), (u_idx, s_idx)), shape=(n_u, n_s))
    a_src.sum_duplicates()
    a_src.data[:] = 1.0
    c_idx = np.searchsorted(cat_ids, books[in_cat])
    a_cat = sparse.csr_matrix((np.ones(int(in_cat.sum()), np.float32), (u_idx[in_cat], c_idx)), shape=(n_u, n_c))
    a_cat.sum_duplicates()
    a_cat.data[:] = 1.0
    deg_u = np.asarray(a_src.sum(axis=1)).ravel()                 # the user's number of source books
    deg_b = np.asarray(a_src.sum(axis=0)).ravel()                 # readers of each source book
    deg_c = np.asarray(a_cat.sum(axis=0)).ravel()                 # readers of each catalog book
    inv = lambda d: np.divide(1.0, d, out=np.zeros_like(d, dtype=np.float64), where=d > 0)
    step2 = sparse.diags(inv(deg_b).astype(np.float32)).dot(a_src.T.tocsr()).tocsr()   # source book -> user
    step3 = sparse.diags(inv(deg_u).astype(np.float32)).dot(a_cat).tocsr()             # user -> catalog book
    step2.data **= alpha
    step3.data **= alpha
    penalty = np.zeros(n_c, np.float32)
    penalty[deg_c > 0] = deg_c[deg_c > 0] ** (-beta)
    own = np.full(n_s, -1, np.int64)                              # catalog column of the same book, if any
    pos = np.searchsorted(cat_ids, src_ids)
    same = (pos < n_c) & (cat_ids[np.minimum(pos, n_c - 1)] == src_ids)
    own[same] = pos[same]
    values, indices, indptr = [], [], [0]
    for start_row in range(0, n_s, block_rows):
        block = (step2[start_row:start_row + block_rows] @ step3).toarray()
        block *= penalty[None, :]
        for off, scores in enumerate(block):
            if own[start_row + off] >= 0:
                scores[own[start_row + off]] = 0
            positive = np.flatnonzero(scores > 0)
            if positive.size > neighbours:            # top `neighbours`, ties to the smaller book id (as rp3b_core)
                thr = np.partition(scores[positive], positive.size - neighbours)[positive.size - neighbours]
                above = positive[scores[positive] > thr]
                tied = positive[scores[positive] == thr]
                positive = np.concatenate((above, np.sort(tied)[:neighbours - above.size]))
            positive.sort()
            indices.append(positive.astype(np.int32))
            values.append(scores[positive].astype(np.float32))
            indptr.append(indptr[-1] + positive.size)
    S = sparse.csr_matrix((np.concatenate(values), np.concatenate(indices), np.asarray(indptr, np.int64)),
                          shape=(n_s, n_c), dtype=np.float32)
    stats = dict(graph_users=int(n_u), source_books=int(n_s), catalog_books=int(n_c), graph_edges=int(a_src.nnz),
                 catalog_edges=int(a_cat.nnz), similarity_nnz=int(S.nnz),
                 similarity_mb=round((S.data.nbytes + S.indices.nbytes + S.indptr.nbytes) / 1e6, 1))
    return dict(S=S, src_ids=src_ids, cat_ids=cat_ids, stats=stats)


def recommend(spark, model, users, alpha, decay=0.0, fallback=(), k=10, batch=1000):
    """Top-k unseen books per user from the graph, filled up with `fallback` (popularity order) if fewer than k.

    users: DataFrame (user_id, hist array<struct<r,book_id>>, shelf array<int>): the user's recent books (any book;
    books that are not source books of S are ignored) and full training shelf (for the filter).
    Returns (DataFrame user_id, book_id, rank; broadcast to destroy; counter() of users that needed the fallback).
    """
    ship(spark)
    sc = spark.sparkContext
    S, src_ids, cat_ids = model["S"], model["src_ids"], model["cat_ids"]
    bc = sc.broadcast((S.data, S.indices, S.indptr, S.shape, src_ids, cat_ids, np.asarray(fallback, np.int64)))
    fb_users = sc.accumulator(0)

    def score(rows):
        data, ind, ptr, shape, src_ids_, cat_ids_, fb = bc.value
        S_ = sparse.csr_matrix((data, ind, ptr), shape=shape)
        rows = iter(rows)
        while True:
            chunk = list(itertools.islice(rows, batch))
            if not chunk:
                break
            r_i, c_i, w_i = [], [], []
            for i, row in enumerate(chunk):
                hist = row[1] or []
                b = np.asarray([h[1] for h in hist], np.int64)
                rr = np.asarray([h[0] for h in hist], np.float64)
                p = np.searchsorted(src_ids_, b)
                ok = (p < len(src_ids_)) & (src_ids_[np.minimum(p, len(src_ids_) - 1)] == b)
                if not ok.any():
                    continue
                w = (1.0 / ok.sum()) ** alpha * (0.5 ** (rr[ok] / decay) if decay > 0 else 1.0)
                r_i.append(np.full(ok.sum(), i))
                c_i.append(p[ok])
                w_i.append(np.broadcast_to(w, (ok.sum(),)))
            U = sparse.csr_matrix((np.concatenate(w_i) if w_i else np.zeros(0),
                                   (np.concatenate(r_i) if r_i else np.zeros(0, int),
                                    np.concatenate(c_i) if c_i else np.zeros(0, int))),
                                  shape=(len(chunk), shape[0]), dtype=np.float32)
            scores = (U @ S_).toarray()
            for i, row in enumerate(chunk):
                shelf = np.asarray(row[2] or [], np.int64)
                s = scores[i]
                q = np.searchsorted(cat_ids_, shelf)
                hit = (q < len(cat_ids_)) & (cat_ids_[np.minimum(q, len(cat_ids_) - 1)] == shelf)
                s[q[hit]] = 0
                cand = np.flatnonzero(s > 0)
                if cand.size > k:
                    thr = np.partition(s[cand], cand.size - k)[cand.size - k]
                    cand = cand[s[cand] >= thr]
                order = cand[np.lexsort((cat_ids_[cand], -s[cand]))][:k]
                recs = [int(x) for x in cat_ids_[order]]
                if len(recs) < k:
                    fb_users.add(1)
                    seen = set(shelf.tolist()) | set(recs)
                    for book in fb:
                        if int(book) not in seen:
                            recs.append(int(book))
                            if len(recs) == k:
                                break
                for rank, book in enumerate(recs, 1):
                    yield int(row[0]), book, rank

    rdd = users.select("user_id", "hist", "shelf").rdd.mapPartitions(score)
    return spark.createDataFrame(rdd, "user_id int, book_id int, rank int"), bc, lambda: fb_users.value


def user_inputs(hist, seen, users):
    """(user_id, hist, shelf) for the given users: recent history as array<struct<r, book_id>> and full shelf."""
    h = (hist.join(users, "user_id", "left_semi").groupBy("user_id")
             .agg(F.sort_array(F.collect_list(F.struct("r", "book_id"))).alias("hist")))
    s = seen.join(users, "user_id", "left_semi").groupBy("user_id").agg(F.collect_set("book_id").alias("shelf"))
    return users.join(h, "user_id", "left").join(s, "user_id", "left")
