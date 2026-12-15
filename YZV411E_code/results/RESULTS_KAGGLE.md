# Kaggle results: fast top-K scoring on one machine, scaling, significance, ALS + popularity mix

Raw numbers: [`metrics_kaggle.jsonl`](metrics_kaggle.jsonl), one JSON line per run (the same format as `metrics.jsonl`).
Report tables generated from it by `report/make_assets.py`: `report/generated/tab_fast_scoring.tex` and
`report/generated/tab_tune_grid.tex`.

**Machine:** a Kaggle CPU notebook with 4 vCPU and about 30 GB RAM. Spark 3.5.5 runs in local mode
(`local[*]`, 18–22 GB driver). The runs use `kaggle/run_kaggle.py` under the account `busraas6`.

**Data:** the time split at the 2017-09-01 cutoff, the same split as in the progress report.

**Scripts:** `src/06_tune_als.py`, `src/10_fast_scoring.py` and `src/11_analysis.py` on Kaggle;
`src/12_cold_start.py` locally (its lines are in `metrics.jsonl`).

## Main result

Spark's built-in scoring (`recommendForUserSubset`) took ~90% of the ALS run time. Two changes make it much
faster without losing accuracy:

1. **Broadcast scoring (exact).** The book factors are sent once to every worker. Each partition then scores
   its users with a numpy matrix product and keeps the top 200 with `argpartition`. There is no shuffle and no
   sort. It returns the same top 10 as Spark (overlap@10 = 1.0 on poetry, identical Recall/MAP on the 10% sample).
2. **Popular-candidate scoring.** This is the same method, but only over the 20,000 books added most often in
   the 62 days before the cutoff. That is 0.9% of the 2.34M books. Recall and MAP stay the same, because ALS
   almost never recommends books outside that list (98.5% of its exact top 10 lies in it, see "coverage"; the
   lists can differ for a few users).

**Full data:** 228M interactions, 291,641 test users, 2,339,248 books, ALS rank 32, α = 10. All times are in
seconds. "Total" includes the shelf filter and the evaluation, which is what the earlier `als_exact_scoring`
runs measured, so the Total column is the fair comparison. The Kaggle rows are the mean of 3 runs, each in its
own notebook session, with the range in brackets (see "Run-to-run variation" below).

| Setup | Cores | Training | Candidates only | Total scoring | Recall@10 | MAP@10 |
|---|---|---|---|---|---|---|
| Laptop (M4), Spark scoring, 20 blocks | 10 | 612 | – | 8,781 | 0.0086 | 0.0058 |
| Dataproc 7 × n2-standard-4, Spark scoring | 28 | 466 | – | 5,084 | 0.0085 | 0.0058 |
| **Kaggle, broadcast scoring** (3 runs) | 4 | 2,898 (1,843–3,463) | 3,435 (2,035–4,174) | **3,735** (2,233–4,504) | 0.0085 | 0.0058 |
| **Kaggle, popular top 20k** (3 runs) | 4 | (same models) | 166 (108–196) | **433** (276–522) | 0.0085 | 0.0058 |
| Kaggle, popular top 50k (1 run) | 4 | (same) | 124 | 297 | 0.0085 | 0.0058 |
| Popularity baseline (no model) | – | – | – | – | 0.0094 | 0.0054 |

**What the numbers show:**
- **Popular-20k vs the cluster:** on 4 cores, scoring is **about 12× faster** than Spark's scoring on the 28-core
  Dataproc cluster (433 s mean vs 5,084 s, both including filter and evaluation; 9.7–18× over the three runs).
- **Broadcast vs the cluster:** exact broadcast scoring on 4 cores is 1.4× faster than the cluster on average
  (1.1–2.3×).
- **Popular-20k vs broadcast, same session:** 8.1–9.0× faster in total, 19–21× faster for the candidates alone.
  This ratio barely changes between sessions, so it is the most reliable speed-up number.
- **End to end** (training plus recommending for all users): 56 min on one 4-vCPU machine on average
  (35–66 min), versus about 93 min on the 7-worker cluster.
- **Training is now the slow step.** It is also the step that scales well on a cluster: 48 min on Kaggle on
  average (31–58 min) vs 8 min on 7 workers.
- **Where the remaining time goes:** with popular-20k, finding the candidates takes only ~40% of the total. The
  rest is the shelf filter (a join with the 224M training rows) and the evaluation.

## Scoring methods on the 10% sample

The models are the same as in the tuning (seed 42): 28,725 test users with factors and 1,392,642 books.

| Method | Rank 32, α 10: candidates / total (s) | Recall@10 | MAP@10 | Rank 64, α 1: candidates / total (s) | Recall@10 | MAP@10 |
|---|---|---|---|---|---|---|
| Spark `recommendForUserSubset` | 1,884 / 1,924 | 0.00906 | 0.00583 | 2,253 / 2,297 | 0.00917 | 0.00618 |
| Broadcast | 258 / 304 | 0.00906 | 0.00583 | 306 / 355 | 0.00917 | 0.00618 |
| Popular 20k | 23 / 60 | 0.00910 | 0.00587 | 24 / 59 | 0.00915 | 0.00617 |
| Popular 50k | 24 / 60 | 0.00906 | 0.00583 | 26 / 60 | 0.00919 | 0.00617 |
| Popular 100k | 45 / 82 | 0.00906 | 0.00583 | 32 / 65 | 0.00917 | 0.00617 |

Candidate generation is 7.3–7.4× faster with broadcast and 82–95× faster with popular-20k. The rank 32, α 10
Recall/MAP match the earlier laptop run (0.0091 / 0.0058).

**Why Spark is slow here:** going from rank 16 to rank 64 made scoring only about 16% slower (1,990 s to 2,310 s), so the time does
not go into arithmetic but into the engine around it (block cross join, shuffle, per-block sorting; not
profiled step by step).

## Data-size curve (10 / 25 / 50 / 100%)

Kaggle notebook `beyond-ratings-curve`: rank 32, α = 10, 3 runs per size in one session (Dec 14), all with the
full-data settings (128 shuffle partitions, 22 GB driver). The 50% split is built from the full split
(`evaluation.derive_split`; on poetry this gives exactly the same rows as building it from scratch). The 100%
row is the 3 full-data runs from the table above, which ran in separate sessions. Mean seconds.

| Sample | Test users | Training | Broadcast: candidates / total | Popular 20k: candidates / total | Recall@10 | MAP@10 |
|---|---|---|---|---|---|---|
| 10% | 28,725 | 960 | 329 / 392 | 26 / 73 | 0.0091 | 0.0058 |
| 25% | 72,433 | 1,540 | 1,002 / 1,114 | 57 / 150 | 0.0089 | 0.0059 |
| 50% | 145,295 | 2,292 | 2,311 / 2,544 | 121 / 300 | 0.0087 | 0.0058 |
| 100% | 291,641 | 2,898 | 3,435 / 3,735 | 166 / 433 | 0.0085 | 0.0058 |

- **Popular-candidate scoring grows linearly with the data:** from 10% to 50% (5× the users) its total time
  grows 4.1×. Its work is users × 20,000 books, and the 20,000 stays fixed.
- **Exact broadcast scoring grows faster than the data:** 6.5× from 10% to 50%, because both the users and the
  books grow (1.39M books at 10%, 2.34M at 100%). Its work is users × all books.
- **Training grows slower than the data** (2.4× from 10% to 50%).
- **Same accuracy at every size:** popular-20k and broadcast give the same Recall/MAP (within 0.00005).
- These 10% times are slower than the earlier 10% runs (broadcast total 392 s vs 304 s) because they use the
  full-data settings (128 instead of 32 shuffle partitions).

## Run-to-run variation

- **Within one session the times are stable:** the standard deviation of the three runs is 1–8% of the mean.
- **Between sessions they are not.** The same full-data job took 1.8–1.9× longer on Dec 14 (three notebooks
  running at once) than on Dec 13 (one notebook): training 3,388 and 3,463 s vs 1,843 s, popular-20k total 522
  and 500 s vs 276 s. Kaggle does not say which CPU a session gets, so the cause is not known. The runner now
  prints the CPU model, so later runs can tell.
- **What to report:** the mean and range of the three runs for the absolute times, and the same-session ratio
  (popular vs broadcast 8–9×) as the stable speed-up. Recall and MAP were identical in all runs (seed 42).

## Tuning grid (validation period)

Validation period: Jul–Aug 2017, 10% sample, 30,029 users. Settings: reg 0.1, 10 iterations, no behavior
weights. Each cell is MAP@10 (Recall@10).

| Rank | α = 1 | α = 5 | α = 10 | α = 40 | Training (s) |
|---|---|---|---|---|---|
| 16 | 0.0070 (0.0089) | 0.0071 (0.0091) | 0.0070 (0.0091) | 0.0067 (0.0089) | 326 |
| 32 | 0.0077 (0.0099) | 0.0074 (0.0098) | 0.0075 (0.0101) | 0.0071 (0.0098) | 584 |
| 64 | **0.0080 (0.0107)** | 0.0080 (0.0107) | 0.0079 (0.0106) | 0.0075 (0.0109) | 1,191 |

Popularity on the same period: MAP 0.0081, Recall 0.0122.

**Findings:**
- **Rank matters; α barely does,** except that α = 40 lowers MAP.
- **ALS vs popularity:** even rank 64 does not beat popularity on validation recall, and only matches it on MAP.
- **Consistency:** the rank 32, α 10 cell matches the earlier laptop tuning exactly.

Each model took 2,300–3,500 s in total, and 65–86% of that was Spark's scoring step. That is what led to the
fast scoring work above.

## Behavior weights (validation period, Colab)

Raw numbers: [`metrics_colab.jsonl`](metrics_colab.jsonl) (the notebook's own output file, downloaded from Google Drive). Same
validation setup as the grid above: 10% sample, rank 32, α = 10, reg 0.1. The confidence of a shelf addition
is `1 + w_read*is_read + w_rating*(rating >= 4) + w_review*is_reviewed`, and a signal counts only if its
`date_updated` is before the cutoff, so there is no leakage.

| Weights (read, rating, review) | Recall@10 | MAP@10 | Change in MAP |
|---|---|---|---|
| **0, 0, 0 (plain implicit ALS)** | **0.01006** | **0.00748** | – |
| 1, 1, 1 | 0.00955 | 0.00704 | −5.9% |
| 1, 3, 3 | 0.00937 | 0.00684 | −8.6% |
| 0, 2, 4 | 0.00975 | 0.00716 | −4.3% |
| Popularity | 0.01222 | 0.00814 | |

- **The weights do not help.** All three weightings are below plain ALS on both metrics. The least harmful one
  (0, 2, 4) gives no weight to `is_read`. This agrees with the earlier laptop test run (weighted ALS MAP 0.0056
  vs 0.0058 for plain ALS).
- **A possible reason (not tested):** what we predict is the next shelf addition, and most of those are new
  "to-read" books. Reading, rating and reviewing describe a different behavior, so giving them more weight may
  move the model away from what it is evaluated on.
- **Consistency check:** the plain cell (0.01006 / 0.00748) is identical to the Kaggle grid cell for rank 32,
  α 10, so Colab and Kaggle give the same model.
- **Cost:** training time is about the same (939–1,156 s weighted vs 954 s plain on Colab's 2 cores). Each
  run took 6,800–7,100 s in total, and ~86% of that was Spark's scoring step, the same bottleneck as on Kaggle.

## Is ALS better than popularity? (significance test)

Kaggle notebook `beyond-ratings-analysis` (`src/11_analysis.py`). Per user, Recall@10 and AP@10 of the two methods
are paired (same user), and the test is on the per-user differences: a 95% bootstrap interval (1,000
resamples of users) and a paired t-test. ALS: rank 32, α = 10, exact scoring over all books.

| Data | Metric | ALS | Popularity | ALS − popularity | 95% interval | p |
|---|---|---|---|---|---|---|
| Full test set (291,641 users) | Recall@10 | 0.00851 | 0.00938 | −9.3% | −0.00116 to −0.00061 | 8e−10 |
| | MAP@10 | 0.00577 | 0.00537 | **+7.5%** | +0.00022 to +0.00057 | 1e−5 |
| 10% test set (28,725 users) | Recall@10 | 0.00906 | 0.01005 | −9.8% | −0.00189 to −0.00001 | 0.04 |
| | MAP@10 | 0.00583 | 0.00607 | −4.0% | −0.00081 to +0.00032 | 0.42 |

- **On the full data both differences are real, in opposite directions:** popularity finds more of the books
  users add (Recall), ALS ranks its hits higher (MAP).
- **On the 10% sample the MAP difference is not significant.** The full data is needed to separate them, which is
  one more reason to make full-data runs cheap.
- **Most users tie:** for 88% of users both methods get the same score, usually 0 (no hit in the top 10).

## Why the popular list loses nothing (coverage)

Share of ALS's top 10, of ALS's 200 candidates, and of the test books that lie in the N books added most in the
62 days before the cutoff. Full test set.

| N | Share of all books | ALS top 10 | ALS top 200 | Test books |
|---|---|---|---|---|
| 1,000 | 0.04% | 73.0% | 57.6% | 15.7% |
| 5,000 | 0.21% | 90.8% | 83.9% | 31.7% |
| 10,000 | 0.43% | 95.2% | 90.1% | 39.5% |
| **20,000** | **0.86%** | **98.5%** | 95.3% | 48.3% |
| 50,000 | 2.1% | 99.6% | 98.7% | 61.2% |
| 100,000 | 4.3% | 99.9% | 99.7% | 71.1% |

- **ALS recommends almost only recent popular books:** 98.5% of its top 10 is in the top 20,000 (0.86% of the
  catalog). Scoring only those books therefore gives the same top 10, which is why popular-candidate scoring is
  both fast and lossless.
- **Half of what users add is outside that list** (48% of test books are inside it). Neither ALS nor popularity
  recommends those long-tail books. This is a limit of the model, not of the candidate list.
- The 10% sample and the validation period give the same picture (top 20k: 97.7% of ALS's top 10).

## ALS + popularity mix

Weighted reciprocal-rank fusion of the two ranked lists (both after the shelf filter):
`score = (1 − λ) / (60 + rank_ALS) + λ / (60 + rank_popularity)`. λ = 0 is ALS, λ = 1 is popularity.
λ was chosen on the 10% validation period only (best MAP@10 at **λ = 0.6**: 0.00985, vs 0.00748 for ALS and
0.00814 for popularity), then used once on each test set.

| Data | Method | Recall@10 | MAP@10 | Mix vs popularity | Mix vs ALS |
|---|---|---|---|---|---|
| Full test set | ALS | 0.00851 | 0.00577 | | |
| | Popularity | 0.00938 | 0.00537 | | |
| | **Mix, λ = 0.6** | **0.01131** | **0.00736** | Recall +20.5%, MAP +37.1% | Recall +32.9%, MAP +27.6% |
| 10% test set | ALS | 0.00906 | 0.00583 | | |
| | Popularity | 0.01005 | 0.00607 | | |
| | **Mix, λ = 0.6** | **0.01155** | **0.00770** | Recall +15.0%, MAP +26.9% | Recall +27.5%, MAP +32.2% |

- **The mix beats both methods on both metrics,** on the full data with p < 1e−60 in all four paired tests
  (10% sample: p < 0.001).
- **The two methods are wrong in different ways,** so combining them helps: popularity adds what is trending
  now, ALS adds what fits the user's own shelf.
- **It costs almost nothing:** the fusion step took 94 s on the full data. Both lists are already computed.

## Cold-start users

Users who added books after the cutoff but have none before it, so ALS has no vector for them. They get the
popularity list. `src/12_cold_start.py`, run locally (lines in `metrics.jsonl`). The user counts match the
cold-start counts of the original split exactly.

| Sample | Cold-start users | Recall@10 | MAP@10 |
|---|---|---|---|
| 10% | 538 | 0.0255 | 0.0225 |
| 25% | 1,396 | 0.0220 | 0.0235 |
| 100% | 5,636 | 0.0215 | 0.0259 |

- **New users follow the trends:** popularity's MAP is about 5× higher for them than for users with history
  (0.0259 vs 0.0054). On average they add 49 books in the two test months, mostly current bestsellers.

## Graph method: RP3β random walk (Gonca)

Work and evidence by Gonca: code `src/13_graph_rp3b.py` and `src/rp3b_core.py` (unit tests in `tests/`), run
notes in `GRAPH_CALISTIRMA.md` and `EXPERIMENTS.md`, original Kaggle outputs with checksums in `results/graph/`
and `results/archives/`.

**Method.** A user–book bipartite graph restricted the same way as the fast scoring: the 20,000 books added most in
the 62 days before the cutoff, and each user's last 200 books. RP3β scores a book by a three-step random walk
(user → book → reader → book) with transition probabilities raised to α, divided by the book's degree to the
power β (popularity penalty); each book keeps its 100 strongest neighbours. Users with fewer than 10 graph
recommendations are filled up with popularity (173 of 28,725 test users).

**Protocol.** 10% sample. α ∈ {0.5, 1} × β ∈ {0, 0.3, 0.6} on the validation period (all 30,029 users), chosen by
MAP@10: **α = 0.5, β = 0.6**. That setting was frozen and run once on the test set (all 28,725 users).

| 10% test set | Recall@10 | MAP@10 |
|---|---|---|
| ALS (rank 32, α 10) | 0.00906 | 0.00583 |
| Popularity | 0.01005 | 0.00607 |
| ALS + popularity mix (λ 0.6) | 0.01155 | 0.00770 |
| **Graph RP3β (α 0.5, β 0.6)** | **0.01571** | **0.01081** |

- **The graph method is the best model so far:** +56% Recall and +78% MAP over popularity on the same users
  (paired bootstrap, 2,000 resamples: Recall +0.0046 to +0.0068, MAP +0.0040 to +0.0055). It is also well ahead
  of ALS and of the mix; that comparison is of means only, a paired test against them is not done yet.
- **Same evaluation:** the popularity row matches ours exactly (0.01005 / 0.00607), so the rows are comparable.
- **Cheap:** about 4 minutes in total on 2 cores (graph preparation 165 s, similarity 9 s, scoring and evaluation
  57 s), with no model training. The candidate list holds 49.8% of the test books, as in the coverage table above.
- **Open:** the full data; a paired test against ALS and the mix; β = 0.6 was the largest value tried, so a larger
  β may be better (validation only).

**Correctness audit (Gonca).** On one trained ALS model, Spark's `recommendForUserSubset` and the broadcast
scoring gave identical ordered top-10 lists for 100 sampled test users, and 981 of their 1,000 exact
recommendations lie inside the popular 20k (the full-data coverage above: 98.5%). Details in
`results/verification/2026-12-14/`.

## Not done

- **LSH** (`src/09_lsh.py`): tested on poetry only. On the 10% sample (Colab, 2 cores) the first setting did
  not finish in several hours and was stopped. On poetry, sign hashing kept about 11% of all books as candidates;
  at that rate this means about 3 billion user–book pairs for 20,000 users. That is far more work than popular-candidate
  scoring (20,000 books per user), so LSH is not needed at this scale.
- **Popular-candidate scoring on a cluster:** not measured. Google Cloud could not be used (the free trial needed
  a prepayment), and the Dataproc numbers above come from the earlier project.
- **Graph method on the full data,** and a paired test of the graph against ALS and the mix.
