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
faster with similar aggregate accuracy in the recorded runs; recommendation lists can differ:

1. **Broadcast scoring (exact).** The book factors are sent once to every worker. Each partition then scores
   its users with a numpy matrix product and keeps the top 200 with `argpartition`. There is no shuffle and no
   sort. A later same-model audit found identical ordered top-10 lists for 100 sampled users; aggregate Recall/MAP also match on the earlier 10% run.
2. **Popular-candidate scoring.** This is the same method, but only over the 20,000 books added most often in
   the 62 days before the cutoff. That is 0.9% of the 2.34M books. Aggregate Recall/MAP are close, but item lists can differ. A later 100-user pilot found 981 of 1000 exact recommendations inside popular-20k.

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
not go into arithmetic. This suggests scoring-engine overhead; attributing the exact cost requires profiling the block cross join, shuffle and sorting.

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

## Not done yet

- **Behavior weights** (read / rating / review): the grid at rank 32, α 10 is running on Colab. The results go
  to `metrics_colab.jsonl` in Google Drive and will be added here.
- **LSH** (`src/09_lsh.py`): tested on poetry so far. With popular-candidate scoring this fast, LSH is now
  mainly a comparison point, not a requirement.
- **Popular-candidate scoring on a cluster:** not measured. Google Cloud could not be used (the free trial needed
  a prepayment), and the Dataproc numbers above come from the earlier project.


## Subsequent verification and graph pilots (14–15 December)

See [CURRENT_STATUS.md](../CURRENT_STATUS.md) for the authoritative scope and next steps.

- Same-model correctness check: 100/100 sampled users have identical ordered Spark/broadcast top-10, with no seen leaks or incomplete lists. Original archive, code hashes and user-level analysis are checked under erification/2026-12-14/.
- Paired bootstrap on those 100 users: both ALS-minus-popularity confidence intervals include zero. Popular-20k contains 981/1000 exact recommendations and 731/1394 targets; there is measurable catalog exclusion.
- Restricted RP3beta validation pilot: alpha=1, beta=0.6 was best among six settings on 1000 validation users with 2000 candidate books; Recall 0.0150855, MAP 0.0131924 versus popularity 0.0124465 / 0.00835637. This is parameter-selection performance, not a final test or ALS comparison. Source log and 14 extracted records are under graph/2026-12-14-p10-c2000/; the original graph output ZIP is still pending.
- A separate 20k/all-validation-users notebook is prepared but has not run.


## Frozen RP3beta test (completed 15 December 2026)

The 20k validation selection alpha=0.5, beta=0.6 was held fixed for one separate p10 test run on all 28,725 eligible users.

| Method | Recall@10 | MAP@10 |
|---|---:|---:|
| Popularity | 0.01004603 | 0.00607127 |
| Raw restricted graph | 0.01569493 | 0.01080445 |
| Graph + popularity fallback | 0.01570963 | 0.01080971 |

For graph+fallback minus popularity, paired 95% bootstrap intervals are Recall [0.00456149, 0.00675967] and MAP [0.00399614, 0.00548831]. Both exclude zero, conditional on this fixed model and user cohort. Source CSV, all four bootstrap intervals, frozen selection and code hashes were independently checked. 173 users required fallback; all final lists have ten items.

Graph preprocessing 165.13 s, similarity construction 9.07 s and evaluation 57.28 s are stage-specific timings; compare with ALS only after matching the timing protocol. Original ZIPs and full experiment provenance are linked in [EXPERIMENTS.md](../EXPERIMENTS.md). This is not a p100 graph result or a direct paired ALS comparison.
