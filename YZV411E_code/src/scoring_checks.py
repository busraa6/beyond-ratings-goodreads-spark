"""Deterministic unseen-item top-K for a small correctness audit, not a timing benchmark."""
from itertools import islice

import numpy as np


def deterministic_topk(scores, book_ids, k=10):
    """Highest finite scores first; ties use ascending book ID, including at the K boundary."""
    scores = np.asarray(scores)
    book_ids = np.asarray(book_ids)
    if scores.ndim != 1 or scores.shape != book_ids.shape:
        raise ValueError("Expected equally sized one-dimensional scores and book IDs")
    if k <= 0:
        raise ValueError("k must be positive")
    if np.isnan(scores).any() or np.isposinf(scores).any():
        raise ValueError("Scores contain NaN or positive infinity")
    eligible = np.flatnonzero(np.isfinite(scores))
    if eligible.size > k:
        cutoff = np.partition(scores[eligible], eligible.size - k)[eligible.size - k]
        above = eligible[scores[eligible] > cutoff]
        tied = eligible[scores[eligible] == cutoff]
        tied = tied[np.argsort(book_ids[tied], kind="stable")[:k - above.size]]
        eligible = np.concatenate((above, tied))
    order = np.lexsort((book_ids[eligible], -scores[eligible]))
    return eligible[order]


def unseen_partition(rows, book_ids, item_matrix, seen, k=10, batch_users=1):
    """Stream bounded user batches; exclude seen items BEFORE selecting the best K.

    Input rows: (user_id, features). Output: (user_id, book_id, rank, score).
    The full item matrix is intended only for a small audit on an existing ALS model.
    """
    if batch_users <= 0:
        raise ValueError("batch_users must be positive")
    iterator = iter(rows)
    ids = np.asarray(book_ids, dtype=np.int32)
    matrix = np.asarray(item_matrix, dtype=np.float32)
    if matrix.ndim != 2 or matrix.shape[0] != ids.size or ids.size == 0:
        raise ValueError("Invalid or empty item factors")
    if not np.isfinite(matrix).all():
        raise ValueError("Non-finite item factors")
    # IDs are sorted once on the driver; searchsorted avoids rebuilding a multi-million-entry dict.
    if ids.size > 1 and np.any(ids[1:] <= ids[:-1]):
        raise ValueError("Book IDs must be unique and sorted")
    while batch := list(islice(iterator, batch_users)):
        user_ids = [int(row[0]) for row in batch]
        factors = np.asarray([row[1] for row in batch], dtype=np.float32)
        if not np.isfinite(factors).all():
            raise ValueError("Non-finite user factors")
        scores = factors @ matrix.T
        for uid, user_scores in zip(user_ids, scores):
            if not np.isfinite(user_scores).all():
                raise ValueError("Non-finite inner products")
            seen_ids = np.asarray(seen.get(uid, ()), dtype=np.int32)
            positions = np.searchsorted(ids, seen_ids)
            in_bounds = positions < ids.size
            positions, seen_ids = positions[in_bounds], seen_ids[in_bounds]
            positions = positions[ids[positions] == seen_ids]
            user_scores[positions] = -np.inf
            chosen = deterministic_topk(user_scores, ids, k)
            for rank, index in enumerate(chosen, 1):
                yield uid, int(ids[index]), rank, float(user_scores[index])
