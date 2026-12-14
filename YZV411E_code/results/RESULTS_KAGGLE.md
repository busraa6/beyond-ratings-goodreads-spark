# Kaggle results: tuning grid, fast top-K scoring, full data on one machine

Raw numbers: [`metrics_kaggle.jsonl`](metrics_kaggle.jsonl), one JSON line per run (the same format as `metrics.jsonl`).
Report tables generated from it by `report/make_assets.py`: `report/generated/tab_fast_scoring.tex` and
`report/generated/tab_tune_grid.tex`.

**Machine:** a Kaggle CPU notebook with 4 vCPU and about 30 GB RAM. Spark 3.5.5 runs in local mode
(`local[*]`, 18–22 GB driver). The runs use `kaggle/run_kaggle.py` under the account `busraas6`.

**Data:** the time split at the 2017-09-01 cutoff, the same split as in the progress report.

**Scripts:** `src/06_tune_als.py` and `src/10_fast_scoring.py`.

## Main result

Spark's built-in scoring (`recommendForUserSubset`) took ~90% of the ALS run time. Two changes make it much
faster without losing accuracy:

1. **Broadcast scoring (exact).** The book factors are sent once to every worker. Each partition then scores
   its users with a numpy matrix product and keeps the top 200 with `argpartition`. There is no shuffle and no
   sort. It returns the same top 10 as Spark (overlap@10 = 1.0 on poetry, identical Recall/MAP on the 10% sample).
2. **Popular-candidate scoring.** This is the same method, but only over the 20,000 books added most often in
   the 62 days before the cutoff. That is 0.9% of the 2.34M books. Recall and MAP stay the same, because ALS
   almost never recommends books outside that list.

**Full data:** 228M interactions, 291,641 test users, 2,339,248 books, ALS rank 32, α = 10. All times are in
seconds. "Total" includes the shelf filter and the evaluation, which is what the earlier `als_exact_scoring`
runs measured, so the Total column is the fair comparison.

| Setup | Cores | Training | Candidates only | Total scoring | Recall@10 | MAP@10 |
|---|---|---|---|---|---|---|
| Laptop (M4), Spark scoring, 20 blocks | 10 | 612 | – | 8,781 | 0.0086 | 0.0058 |
| Dataproc 7 × n2-standard-4, Spark scoring | 28 | 466 | – | 5,084 | 0.0085 | 0.0058 |
| **Kaggle, broadcast scoring** | 4 | 1,843 | 2,035 | **2,233** | 0.0085 | 0.0058 |
| **Kaggle, popular top 20k** | 4 | 1,843 | 108 | **276** | 0.0085 | 0.0058 |
| Kaggle, popular top 50k | 4 | (same) | 124 | 297 | 0.0085 | 0.0058 |
| Popularity baseline (no model) | – | – | – | – | 0.0094 | 0.0054 |

**What the numbers show:**
- **Popular-20k vs the cluster:** on 4 cores, scoring is **18× faster** than Spark's scoring on the 28-core
  Dataproc cluster (276 s vs 5,084 s, both including filter and evaluation).
- **Broadcast vs the cluster:** exact broadcast scoring on 4 cores is 2.3× faster than the cluster.
- **End to end** (training plus recommending for all users): about 35 min on one 4-vCPU machine, versus about
  93 min on the 7-worker cluster.
- **Training is now the slow step.** It is also the step that scales well on a cluster: 31 min on Kaggle vs
  8 min on 7 workers.
- **Where the remaining time goes:** with popular-20k, finding the candidates takes only 108 of the 276 s. The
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
not go into arithmetic. It goes into Spark's block cross join, shuffle and per-block sorting.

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

## Not done

- **LSH** (`src/09_lsh.py`): tested on poetry only. On the 10% sample (Colab, 2 cores) the first setting did
  not finish in several hours and was stopped. On poetry, sign hashing kept about 11% of all books as candidates;
  at that rate this means about 3 billion user–book pairs for 20,000 users. That is far more work than popular-candidate
  scoring (20,000 books per user), so LSH is not needed at this scale.
- **Popular-candidate scoring on a cluster:** not measured. Google Cloud could not be used (the free trial needed
  a prepayment), and the Dataproc numbers above come from the earlier project.
