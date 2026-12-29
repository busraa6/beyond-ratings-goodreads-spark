"""Restricted-graph RP3beta: sparse transitions, blockwise similarities, deterministic pruning.

Pui = (Duser^-1 A)^alpha, Piu = (Ditem^-1 A.T)^alpha.
S = top_neighbours(Piu @ Pui @ diag(item_degree^-beta)), with its diagonal removed.
Scores = Pui @ S. For binary edges the first normalization is constant within each user's profile.
This is a restricted/top-neighbour variant, not a simulation of random walks on the full Goodreads graph.
"""
import numpy as np
from scipy import sparse


def transitions(adjacency, alpha=1.0):
    if not np.isfinite(alpha) or alpha <= 0:
        raise ValueError("alpha must be finite and positive")
    graph = sparse.csr_matrix(adjacency, dtype=np.float32, copy=True)
    graph.sum_duplicates()
    graph.eliminate_zeros()
    if graph.shape[1] == 0 or not np.isfinite(graph.data).all() or (graph.data < 0).any():
        raise ValueError("Invalid graph adjacency")
    graph.data[:] = 1.0
    user_degree = np.asarray(graph.sum(axis=1)).ravel()
    item_degree = np.asarray(graph.sum(axis=0)).ravel()
    inv_u = np.zeros_like(user_degree)
    inv_i = np.zeros_like(item_degree)
    np.divide(1.0, user_degree, out=inv_u, where=user_degree > 0)
    np.divide(1.0, item_degree, out=inv_i, where=item_degree > 0)
    pui = sparse.diags(inv_u).dot(graph).tocsr()
    piu = sparse.diags(inv_i).dot(graph.T).tocsr()
    pui.data **= alpha
    piu.data **= alpha
    return pui, piu, item_degree


def similarity(pui, piu, item_degree, beta=0.3, neighbours=100, block_rows=64):
    if not np.isfinite(beta) or beta < 0 or neighbours < 1 or block_rows < 1:
        raise ValueError("Invalid beta, neighbour count or block size")
    n_items = pui.shape[1]
    if piu.shape != (n_items, pui.shape[0]) or len(item_degree) != n_items:
        raise ValueError("Transition shapes do not match")
    penalty = np.zeros(n_items, dtype=np.float32)
    nonzero = item_degree > 0
    penalty[nonzero] = item_degree[nonzero] ** (-beta)
    values, indices, indptr = [], [], [0]
    for start in range(0, n_items, block_rows):
        # Never allocate the full N x N dense matrix. Sparse multiplication can still use temporary memory.
        block = (piu[start:start + block_rows] @ pui).toarray()
        block *= penalty[None, :]
        for offset, scores in enumerate(block):
            scores[start + offset] = 0
            positive = np.flatnonzero(scores > 0)
            if positive.size > neighbours:
                threshold = np.partition(scores[positive], positive.size - neighbours)[positive.size - neighbours]
                above = positive[scores[positive] > threshold]
                tied = positive[scores[positive] == threshold]
                positive = np.concatenate((above, np.sort(tied)[:neighbours - above.size]))
            # Columns are ascending actual book IDs; this makes tied neighbour pruning deterministic.
            positive.sort()
            indices.append(positive.astype(np.int32))
            values.append(scores[positive].astype(np.float32))
            indptr.append(indptr[-1] + positive.size)
    return sparse.csr_matrix((np.concatenate(values), np.concatenate(indices), np.asarray(indptr)),
                             shape=(n_items, n_items), dtype=np.float32)


def recommend(user_transition, item_similarity, book_ids, seen_books, popular_books, k=10):
    """Return raw graph recommendations and a separately labelled popularity-filled list."""
    ids = np.asarray(book_ids)
    if ids.ndim != 1 or ids.size != item_similarity.shape[0] or (np.diff(ids) <= 0).any():
        raise ValueError("Catalog IDs must be unique and ascending")
    scores = np.asarray((user_transition @ item_similarity).toarray()).ravel()
    if not np.isfinite(scores).all():
        raise ValueError("Non-finite graph scores")
    seen = set(int(book) for book in seen_books)
    positions = np.array([i for i in np.flatnonzero(scores > 0) if int(ids[i]) not in seen], dtype=int)
    order = np.lexsort((ids[positions], -scores[positions]))
    raw = [int(ids[index]) for index in positions[order[:k]]]
    filled = raw.copy()
    selected = set(filled)
    for book in popular_books:
        book = int(book)
        if len(filled) >= k:
            break
        if book not in seen and book not in selected:
            filled.append(book)
            selected.add(book)
    return raw, filled


def popularity_recommendations(ranked_books, seen_books, k=10):
    seen = set(seen_books)
    selected = []
    for book in ranked_books:
        if int(book) not in seen:
            selected.append(int(book))
            if len(selected) == k:
                break
    return selected


def rank_metrics(recommendations, targets, k=10):
    truth = set(targets)
    recs = list(recommendations)[:k]
    if not truth or len(set(recs)) != len(recs):
        raise ValueError("Nonempty targets and unique recommendations are required")
    hits, precision_sum = 0, 0.0
    for rank, book in enumerate(recs, 1):
        if book in truth:
            hits += 1
            precision_sum += hits / rank
    return hits / len(truth), precision_sum / min(k, len(truth))
