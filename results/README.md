# Results in detail: fast top-K scoring on one machine, scaling, significance, ALS + popularity mix, graph method

Raw numbers: [`metrics_kaggle.jsonl`](metrics_kaggle.jsonl), one JSON line per run (the same format as `metrics.jsonl`).
The laptop and Dataproc runs are in [`metrics.jsonl`](metrics.jsonl), the behaviour-weight tuning in
[`metrics_colab.jsonl`](metrics_colab.jsonl). The final report's tables are generated from these files by `report/make_assets.py`.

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
runs measured, so the Total column is the fair comparison. The Kaggle rows are the mean of the runs, each in its
own notebook session, with the range in brackets (see "Run-to-run variation" below).

| Setup | Cores | Training | Candidates only | Total scoring | Recall@10 | MAP@10 |
|---|---|---|---|---|---|---|
| Laptop (M4), Spark scoring, 20 blocks | 10 | 612 | – | 8,781 | 0.0086 | 0.0058 |
| Dataproc 7 × n2-standard-4, Spark scoring | 28 | 466 | – | 5,084 | 0.0085 | 0.0058 |
| **Kaggle, broadcast scoring** (4 runs) | 4 | 2,909 (1,843–3,463) | 3,517 (2,035–4,174) | **3,827** (2,233–4,504) | 0.0085 | 0.0058 |
| **Kaggle, popular top 20k** (4 runs) | 4 | (same models) | 169 (108–196) | **448** (276–522) | 0.0085 | 0.0058 |
| Kaggle, popular top 50k (1 run) | 4 | (same) | 124 | 297 | 0.0085 | 0.0058 |
| **Kaggle, bounded (exact)** (1 run, alone) | 4 | 2,942 | 220 | **234** | 0.0085 | 0.0058 |
| Popularity baseline (no model) | – | – | – | – | 0.0094 | 0.0054 |

**What the numbers show:**
- **Bounded scoring is exact and the fastest:** 234 s for all 291,641 users, 22× faster than Spark on the
  28-core cluster, 18× faster than exact broadcast and 2.1× faster than popular-20k in the same session, with
  exactly the same top 10 as scoring every book (overlap@10 = 1.0). See "Exact scoring with a bound" below.
- **Popular-20k vs the cluster:** on 4 cores, scoring is **about 11× faster** than Spark's scoring on the 28-core
  Dataproc cluster (448 s mean vs 5,084 s, both including filter and evaluation; 9.7–18× over the four runs).
- **Broadcast vs the cluster:** exact broadcast scoring on 4 cores is 1.3× faster than the cluster on average
  (1.1–2.3×).
- **Popular-20k vs broadcast, same session:** 8.1–9.0× faster in total, 19–21× faster for the candidates alone.
  This ratio barely changes between sessions, so it is the most reliable speed-up number.
- **End to end** (training plus recommending for all users): 56 min on one 4-vCPU machine on average
  (35–66 min; 53 min in the solo run with bounded scoring), versus about 93 min on the 7-worker cluster.
- **Training is now the slow step.** It is also the step that scales well on a cluster: 48 min on Kaggle on
  average (31–58 min) vs 8 min on 7 workers.
- **Where the remaining time goes:** with popular-20k, finding the candidates takes only ~40% of the total. The
  rest is the shelf filter (a join with the 224M training rows) and the evaluation.

## Exact scoring with a bound: rare books only when needed

Question: is it acceptable to score only the 20,000 popular books? Popular-20k gives the same Recall/MAP, but not
always the same lists (overlap with the exact top 10: 98.5% on the full data). The `bounded` method
(`topk.bounded_top_unseen`, `10_fast_scoring.py --methods bounded`) keeps the speed and makes the result exact:

1. Every user is scored against the popular 20k; books already on the shelf are skipped (the shelf travels with
   the user to the worker, so there is no join with the 224M training rows). s₁₀ is the user's 10th best score.
2. A rare book v can only enter the top 10 if u·v > s₁₀, and u·v ≤ ‖u‖·‖v‖. The rare books are sorted by
   length ‖v‖, so the only candidates are a prefix: books with ‖v‖ > s₁₀ / ‖u‖. Only that prefix is scored.

The result is provably the exact top 10 unseen books (tested against brute force on random data, including
edge cases). Kaggle notebook `beyond-ratings-bound`, run alone, CPU "Intel Xeon @ 2.20GHz", 4 cores:

| Data | Method | Candidates | Total | Recall@10 | MAP@10 | Overlap with exact | Distinct books |
|---|---|---|---|---|---|---|---|
| Full | Broadcast (exact) | 3,763 | 4,102 | 0.00851 | 0.00577 | (reference) | 9,040 |
| Full | Popular 20k | 178 | 492 | 0.00854 | 0.00579 | 98.5% | 6,652 |
| Full | **Bounded (exact)** | 220 | **234** | 0.00851 | 0.00577 | **100%** | 9,120 |
| 10% | Broadcast (exact) | 223 | 274 | 0.00906 | 0.00583 | (reference) | 5,575 |
| 10% | Popular 20k | 21 | 61 | 0.00910 | 0.00587 | 97.7% | 4,693 |
| 10% | **Bounded (exact)** | 32 | **36** | 0.00906 | 0.00583 | **100%** | 5,587 |

- **Rare books are needed for almost every user, but only a few:** 1,384 rare books per user on average, 0.06%
  of the 2.32M rare books. So "mostly popular books, rare ones only where they can matter" is exactly what happens.
- **Faster than popular-only:** it scores a few more books, but moving the shelf filter into the worker removes the
  big join, which was most of popular-20k's total time.
- **More diverse than popular-only:** 9,120 different books recommended vs 6,652.
- "Distinct books" counts the different books in all users' top-10 lists (catalog coverage).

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

## Core scaling (1, 2, 4 cores)

Kaggle notebook `beyond-ratings-cores` (Dec 16, run alone): the same 10% job (rank 32, α 10, 28,725 test users)
with `SPARK_MASTER` = `local[1]`, `local[2]` and `local[4]` in one session. Times in seconds; Recall/MAP were
identical on every core count (the same as in the tables above).

| Cores | ALS training | Broadcast: scoring / total | Popular 20k: scoring / total | Bounded: scoring / total | Peak RAM (bounded) |
|---|---|---|---|---|---|
| 1 | 858 | 565 / 667 | 39 / 133 | 62 / 67 | 6.0 GB |
| 2 | 622 | 297 / 356 | 24 / 77 | 39 / 42 | 9.4 GB |
| 4 | 726 | 260 / 314 | 29 / 79 | 40 / 43 | 15.7 GB |

- **1 → 2 cores: 1.4–1.9× faster** (broadcast total 1.87×, popular 1.72×, bounded 1.57×, training 1.38×).
- **2 → 4 cores: no further gain** (0.86–1.13×). The most likely reason is that Kaggle's 4 vCPUs are 2 physical
  cores with 2 hyper-threads each (not checked: Kaggle reports only "Intel Xeon @ 2.20GHz"); the arithmetic
  parts (broadcast scoring) gain a little from the extra threads, the rest does not.
- **Memory grows with cores** (each task holds its own copy of the user block and partial top-k lists), so on a
  small machine fewer cores is the safer setting.
- **The ranking of the methods does not change with cores:** bounded is the fastest exact method on every core
  count (10× faster than broadcast on 1 core, 7–9× on 2 and 4).
- So the speed-ups in this report come from doing less work, not from more cores; a real cluster test would
  still be needed for scaling beyond one machine (see "Not done").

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
  and 500 s vs 276 s. A fourth run alone on Dec 15 was also slow (training 2,942 s, popular total 492 s), so
  running notebooks in parallel is not the whole cause. Kaggle reports the CPU only as "Intel Xeon @ 2.20GHz".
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
- **Most users tie:** for 89% of users both methods get the same score, usually 0 (no hit in the top 10).

## Why the popular list loses nothing (coverage)

Share of ALS's top 10, of ALS's 200 candidates, and of the test books that lie in the N books added most in the
62 days before the cutoff. Full test set.

| N | Share of all books | ALS top 10 | ALS top 200 | Test books |
|---|---|---|---|---|
| 1,000 | 0.04% | 73.0% | 57.6% | 15.7% |
| 5,000 | 0.21% | 90.8% | 83.9% | 31.7% |
| 10,000 | 0.43% | 95.2% | 90.1% | 39.5% |
| **20,000** | **0.85%** | **98.5%** | 95.3% | 48.3% |
| 50,000 | 2.1% | 99.6% | 98.7% | 61.2% |
| 100,000 | 4.3% | 99.9% | 99.7% | 71.1% |

- **ALS recommends almost only recent popular books:** 98.5% of its top 10 is in the top 20,000 (0.85% of the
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

**Tuned ALS (rank 64, α 1) in the same comparison** (Kaggle notebook `beyond-ratings-cores`, 10% only). λ chosen
on validation again: **λ = 0.5** (MAP 0.01001).

| 10% test set | Recall@10 | MAP@10 | ALS training |
|---|---|---|---|
| ALS rank 64, α 1 | 0.00917 | 0.00618 | 1,535 s |
| Popularity | 0.01005 | 0.00607 | |
| Mix (rank 64), λ = 0.5 | 0.01224 | 0.00770 | |
| Mix (rank 32), λ = 0.6, from above | 0.01155 | 0.00770 | about 730 s (same machine) |

- **The tuned ALS is still not significantly different from popularity** (Recall −8.8%, p = 0.07; MAP +1.7%,
  p = 0.74), so the earlier conclusion does not depend on the ALS setting.
- **Its mix is only slightly better** (Recall +6%, MAP equal) for about twice the training time, so the
  report keeps rank 32, α 10. Mix vs popularity +21.8% / +26.8%, vs ALS +33.5% / +24.7% (all p < 1e−6).
- The graph method (below) is far ahead of both mixes on the same test set (Recall 0.0246, MAP 0.0153).

## Graph method: random walk RP3β (best model)

A three-step random walk on the user–book graph (user → book → its readers → their books), with exponent α
on the step probabilities and a popularity penalty β on the target book (Christoffel et al. 2015; Paudel et
al. 2016). Gonca's 10% pilot (`13_graph_rp3b.py`) is scaled up in `src/graph.py` + `src/14_graph.py`.
`graph.py` with `start=popular, decay=0` gives exactly her top 10, checked on synthetic data.
- **Where the work runs:** the book–book matrix is built once on the driver (scipy, sparse). The scoring and the shelf
  filter then run in the Spark workers, with the matrix broadcast to them, as in the bounded ALS scoring.
- **Driver memory:** her version collected every user's shelf on the driver, which does not fit for 291k users.
- **Two new options:**
  - `start=all`: the walk may start from any of the user's recent books, not only popular ones.
  - `decay`: recent books count more, with weight 0.5^(position / decay), position 0 = the latest book.

**Tuning (10% validation period, MAP@10; Notebook `beyond-ratings-graph`, 16 Dec).** First an α × β grid with
Gonca's other settings (last 200 books, 100 neighbours, walk from popular books), then one setting at a time:

| Step | Tried | Best | MAP@10 |
|---|---|---|---|
| α × β grid | α 0.5 / 0.75 / 1, β 0.4 / 0.6 / 0.8 / 1 | α 0.5, β 0.6 (Gonca's choice) | 0.0124 |
| Neighbours per book | 50, 100, 200 | 200 | 0.0128 |
| History (user's last H books) | 50, 100, 200, 400 | **50** | 0.0156 |
| Recency decay (half-life in books) | none, 10, 30, 100 | 30 | 0.0171 |
| Catalog (target books) | 20k, 50k | 20k | (50k: 0.0149) |
| Walk start | popular books, any book | **any book** | **0.0173** |

Together: **+40% MAP** over the pilot setting on validation. Using only the user's recent books gave the biggest
gain: what someone read in the last weeks predicts the next weeks much better than their whole shelf.

**Test sets (same users, targets and shelf filter as every other method):**

| Data | Method | Recall@10 | MAP@10 | Distinct books in top 10s |
|---|---|---|---|---|
| 10% | Popularity | 0.01005 | 0.00607 | |
| | ALS (rank 32, α 10) | 0.00906 | 0.00583 | |
| | Graph, Gonca's pilot setting | 0.01571 | 0.01081 | |
| | **Graph, tuned** | **0.02460** | **0.01532** | |
| Full | Popularity | 0.00938 | 0.00537 | 71 |
| | ALS (rank 32, α 10) | 0.00851 | 0.00577 | 9,040 |
| | Mix ALS + popularity (λ 0.6) | 0.01131 | 0.00736 | |
| | **Graph, tuned** | **0.02979** | **0.01977** | **19,220** |

- **The graph is the best model by far:** on the full data recall is +218% vs popularity, +250% vs ALS and +163% vs
  the mix; MAP is +268%, +243% and +169%. All six paired tests have p ≈ 0 (t between 81 and 103, 291,641 users).
  The graph wins for 46–50k users and loses for 12–18k; the rest are ties (no hit for either method).
- **Graph + ALS does not help:** in the fusion, validation picked λ = 1, i.e. the graph alone. MAP rose steadily
  from ALS alone (0.0075) to the graph alone (0.0173), so ALS adds nothing the graph does not already have.
- **More diverse:** 19,220 different books across all top-10 lists, twice as many as ALS and 270× popularity.
- **Few users need the popularity fallback:** with the walk from any book, only 44 of 291,641 users get fewer than 10
  graph books. With the walk from popular books only, it was 163 of 30k on the 10% sample.

**Speed (full data, one 4-vCPU Kaggle session, seconds):**

| Stage | Graph | ALS pipeline |
|---|---|---|
| Popular list | 9 | |
| Recent history + shelves (Spark shuffles) | 308 | |
| Model: graph build (driver, scipy) / ALS training | 126 | 1,972–2,942 |
| Scoring + shelf filter (workers) | 171 | 234 (bounded, exact) |
| **Total** | **623** | **≈ 2,200–3,200** |

- **Faster than ALS end to end:** 3.5–5× faster, and 3× more accurate. The book–book matrix has 107.5M non-zeros
  (866 MB) for 1.57M source books × 20k catalog books. The run peaked at 14 GB RAM.
- **Half the time is data preparation:** each user's last 50 books and the shelf for the filter, two Spark shuffles over
  the 224M training rows. The graph itself takes about 2 minutes.

**Why it works (examples):** for the example users ([`examples_interactions_p100_test.md`](examples_interactions_p100_test.md)),
the graph's list is mostly the **next volumes of series the user is reading**: Y: The Last Man vol. 2–5,
Persepolis 2, Gentleman Bastard #2–3. ALS and popularity suggest general bestsellers. The example users were picked
by "has a hit in the mix", so they favour the mix: the graph has hits for 1 of the 5 users.
How much of the gain is series continuation is measured in the notebook `beyond-ratings-series` (below).

### Round 2: search around the edges (notebook `beyond-ratings-graph2`, 16 Dec)

Round 1 ended with α 0.5 and history 50 at the edge of their grids, so round 2 searched around them. Like
round 1, it started with an α × β grid and then changed one setting at a time. The round-1 setting is inside
the grid and gave the same validation MAP again (0.0173), so the two rounds are comparable.

| Step | Tried | Best | MAP@10 |
|---|---|---|---|
| α × β grid (history 50, 200 neighbours, decay 30, any start) | α 0.25 / 0.35 / 0.5, β 0.5 / 0.6 / 0.7 | α 0.35, β 0.5 | 0.0197 |
| History | 20, 30, 50, 75 | 50 (again) | 0.0197 |
| Recency decay | 15, 30, 60 | 15 | 0.0205 |
| Neighbours per book | 200, 400 | 400 | 0.0208 |
| Catalog (target books) | 10k, 20k, 30k | 30k | **0.0210** |

Validation MAP +21% over round 1 (0.0173 → 0.0210). A smaller β (less popularity penalty) helped most.

| Test set | Round 1: Recall / MAP | Round 2: Recall / MAP | Change |
|---|---|---|---|
| 10% | 0.02460 / 0.01532 | **0.02853 / 0.01892** | +16% / +23% |
| Full | 0.02979 / 0.01977 | **0.03056 / 0.02100** | +2.6% / +6.2% |

- **The gain is much smaller on the full data** than on the 10% sample the settings were tuned on. Tuning on
  a sample transfers only partly. On the full data, a book has far more readers, so the graph is already
  denser and the extra neighbours and catalog books add less. The two rounds were not paired-tested against
  each other.
- **Cost:** the matrix grows from 107.5M to 157.6M non-zeros (1.27 GB; 30k catalog books, 400 neighbours).
  The full run took 1,094 s: popular 13, history + shelves 487, build 216, scoring 367. Peak RAM was 16.9 GB.
  History + shelves is the same work as in round 1 (308 s), so about 180 s of the difference is the Kaggle
  session. Build and scoring roughly doubled because of the larger matrix.
- **Still faster than ALS:** 1,094 s vs about 2,200–3,200 s for ALS training + bounded scoring.
- **More diverse:** 26,914 distinct books in the top-10 lists (round 1: 19,220).
- **Still at the edge:** β 0.5, decay 15, 400 neighbours and the 30k catalog are again at the grid edge.
  Validation gains are now small per step (+1–4%), and the full data gains less than the sample, so the
  tuning stops here. The report uses round 2 as the final graph setting and round 1 for the paired tests and
  the fusion, which were run with it.

### Is it just "the next book of the series"? (notebook `beyond-ratings-series`, 16 Dec)

**Building a series map.** The dataset's own series ids do not connect the volumes of a series: each id
covers the editions of one work. For example, Harry Potter 1 and 2 have different ids. `src/series_map.py`
therefore groups books by (series title, first author). The result has 142,911 series; the 82,922 with 2–100
works are used, covering 665,846 books.

**What `src/15_series.py` measures** (graph setting from round 2):
- the share of test books that continue a series the user had already started;
- the share of each method's recommendations and hits that are such books;
- a plain **series rule**: for each series in the user's last 50 books, the works the user has not read yet,
  most recent series first, then the most-read works; filled with popularity;
- the **graph without series books**: series continuations removed from the graph's top 50, then the top 10;
- **graph + series rule**: weighted RRF, λ chosen on validation (λ = 0.3, MAP 0.0223 vs 0.0210 graph alone).

**How common series continuation is:** 11.0% of the test books continue a series the user started; 39% of
users have at least one such book. The 10% sample gives the same picture (11.0%, 39%).

| Full test set (291,641 users) | Recall@10 | MAP@10 | Series books in the recommendations | Series books among the hits |
|---|---|---|---|---|
| Popularity | 0.00938 | 0.00537 | 3.1% | 5.7% |
| ALS (rank 32, α 10) | 0.00851 | 0.00577 | | |
| Mix ALS + popularity | 0.01131 | 0.00736 | | |
| **Series rule** | 0.01965 | 0.01654 | 94.4% | 97.0% |
| Graph without series books | 0.02094 | 0.01321 | 0% | 0% |
| Graph (round 2) | 0.03056 | 0.02100 | 23.9% | 36.6% |
| **Graph + series rule (λ 0.3)** | **0.03132** | **0.02197** | | |

- **Series are a big part of the signal.** A plain series rule, with no model at all, beats popularity
  (+109% Recall, +208% MAP), ALS and the ALS + popularity mix. The graph finds these books on its own:
  37% of its hits are series continuations, against 6% for popularity.
- **But the graph is not only series:** with every series book removed, it still beats popularity by +123%
  Recall and +146% MAP, and the mix by +85% / +80%. 78% of its hits remain (66,885 of 85,971); the
  freed slots are filled with other good books. The graph also beats the series rule (+56% Recall,
  +27% MAP). All these paired tests have p ≈ 0.
- **Adding the series rule to the graph helps a little:** +2.5% Recall and +4.6% MAP (p < 1e−14). It wins for
  fewer users than it loses (12,452 vs 23,143 on MAP), but its wins are larger. The rule moves a series volume
  higher for readers who are in the middle of a series, and pushes a hit down for others.
- **10% sample:** same picture. Series rule R 0.0196 / MAP 0.0157; graph without series 0.0190 / 0.0114;
  graph 0.0285 / 0.0189; graph + series 0.0290 / 0.0199 (Recall +1.5%, p = 0.15; MAP +5.2%, p = 1e−4).
- **Cost:** the series rule as written took 1,926 s on the full data (a window over 64.7M user–series rows),
  more than the graph itself (1,141 s in this run). It would be much cheaper as a lookup table, but it was not
  optimized, since it only adds 2–5%.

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

## Graph method: RP3β random walk, 10% pilot (Gonca)

The full-data runs, the two tuning rounds and the series check that build on this pilot are in
"Graph method: random walk RP3β (best model)" above.

Work and evidence by Gonca: code `src/13_graph_rp3b.py` and `src/rp3b_core.py` (unit tests in `tests/`), run
notes in [`pilot/README.md`](pilot/README.md), original Kaggle outputs with checksums in `results/pilot/graph/`
and `results/pilot/archives/`.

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
- **Open at the time of the pilot, done since:** the full data, the paired tests against ALS and the mix, and a wider
  α × β search (larger β did not help: round 2 picked β 0.5). See "Graph method: random walk RP3β (best model)" above.

**Correctness audit (Gonca).** On one trained ALS model, Spark's `recommendForUserSubset` and the broadcast
scoring gave identical ordered top-10 lists for 100 sampled test users, and 981 of their 1,000 exact
recommendations lie inside the popular 20k (the full-data coverage above: 98.5%). Details in
`results/pilot/verification/2026-12-14/`.

## Not done

- **LSH** (`src/09_lsh.py`): tested on poetry only. On the 10% sample (Colab, 2 cores) the first setting did
  not finish in several hours and was stopped. On poetry, sign hashing kept about 11% of all books as candidates;
  at that rate this means about 3 billion user–book pairs for 20,000 users. That is far more work than popular-candidate
  scoring (20,000 books per user), so LSH is not needed at this scale.
- **Popular-candidate scoring on a cluster:** not measured. Google Cloud could not be used (the free trial needed
  a prepayment), and the Dataproc numbers above come from the earlier project.
- **Graph method on a cluster:** not measured (no Google Cloud). The graph build runs on the driver only; for
  much larger data it would need a distributed sparse product (e.g. block-wise in Spark).
