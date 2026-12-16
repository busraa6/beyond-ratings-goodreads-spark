# Next steps toward the final report

This is the working to-do list, kept up to date as things finish. Results go to `results/` (Kaggle runs:
`metrics_kaggle.jsonl`, local runs: `metrics.jsonl`) and are summarized in `results/RESULTS_KAGGLE.md`.

**Main claim to support:** once the scoring step stops using Spark's built-in method, one 4-core machine
recommends for all 291k users faster than the 28-core cluster (about 12× on average over 3 runs), with the same
accuracy. Second finding: an ALS + popularity mix beats both methods clearly. Each step below either
makes that claim more solid or fills a gap from the proposal.

## Kaggle and local analyses (free)

Kaggle notebooks (account busraas6): push with `bash kaggle/push.sh <profile>`, download with
`kaggle kernels output busraas6/beyond-ratings-<profile> -p <folder>`, then append the new lines to
`results/metrics_kaggle.jsonl`. The code is tested on the poetry subset first.

| # | Step | Why | Script / where | Status |
|---|---|---|---|---|
| 1 | **Repeats of the full-data run** (2 more, 3 in total) | The Kaggle numbers are single runs; the report needs mean ± sd | `10_fast_scoring.py --pct 100`, Kaggle notebook `beyond-ratings-repeats` | **done** (15 Dec): popular-20k total 433 s mean (276–522), broadcast 3,735 s (2,233–4,504); cluster 5,084 s. Sessions differed 1.9× in speed (cause unknown; the runner now logs the CPU). Optional: one more run alone to check. |
| 2 | **Data-size curve** 10 / 25 / 50 / 100% with fast scoring, 3 runs per size | The proposal promised runtime curves over the nested samples; 50% was never run | `10_fast_scoring.py`, Kaggle notebook `beyond-ratings-curve` (50% split derived from the full split) | **done** (15 Dec): popular scoring grows linearly with the data, broadcast faster than linearly; same accuracy at every size |
| 3 | **Significance test** ALS vs popularity | ALS and popularity are close; the report needs to say whether the difference is real | `11_analysis.py` (paired per-user test + bootstrap CI), Kaggle notebook `beyond-ratings-analysis` | **done** (15 Dec): full data, popularity has higher Recall (ALS −9.3%, p 8e−10), ALS higher MAP (+7.5%, p 1e−5); at 10% MAP not significant |
| 4 | **Why the popular list loses nothing** | Show what share of ALS's top 10 and of the test books lies in the top N recent books, for several N | `11_analysis.py` (coverage) | **done**: the top 20k (0.85% of books) hold 98.5% of ALS's top 10 but only 48% of the test books |
| 5 | **ALS + popularity mix** | May beat both; the weight is tuned on the validation period, then tested once | `11_analysis.py` (weighted rank fusion) | **done**: λ = 0.6 from validation; full data Recall 0.0113, MAP 0.0074, beats popularity (+21% / +37%) and ALS (+33% / +28%), p < 1e−60 |
| 6 | **Cold-start users** | Promised in the proposal: users with no history get popularity, reported separately | `12_cold_start.py`, local (small job on the raw Parquet) | **done** (14 Dec, `metrics.jsonl`): full data 5,636 cold-start users, popularity Recall@10 0.0215, MAP@10 0.0259 (10%: 538 users, 0.0255 / 0.0225) |
| 7 | **Graph method: random walk RP3β** (Gonca's pilot, then scaled up) | The best model so far: at 10% test Recall 0.0157, MAP 0.0108 (Gonca, α 0.5, β 0.6; PR #7). Next: run it on the full data and compare quality and speed with ALS, popularity and the mix on the same users | `graph.py` + `14_graph.py` (same model as her `rp3b_core.py`, checked to give identical lists; scoring in the Spark workers so it fits the full data; new options: walk starting from any recent book, recency weighting); `11_analysis.py --graph-from-validation` (paired tests, graph + ALS fusion, examples) | **done** (16 Dec): best on validation α 0.5, β 0.6, last 50 books, 200 neighbours, recency decay 30 days, walk from any book (10% val MAP 0.0173 vs 0.0124 for Gonca's setting, +40%). **Full test: Recall 0.0298, MAP 0.0198** vs popularity 0.0094/0.0054, ALS 0.0085/0.0058, mix 0.0113/0.0074 (+218% / +268% vs popularity, p≈0); 19,220 distinct books; 623 s end to end with no ALS training (ALS training alone 1,972–2,942 s). Graph + ALS fusion: validation picks λ = 1 (graph alone), ALS adds nothing. Open: α and history best at the edge of the grid (try α 0.25, history 25) |

## Strengthening the weak spots (added 15 Dec)

| # | Step | Weak spot it answers | Script / where | Status |
|---|---|---|---|---|
| 11 | **Exact fallback for rare books** (method `bounded`): score the popular 20k first, then for each user also score the rare books that could still beat their 200th candidate. Bound: a book's score is at most ‖user‖·‖book‖, so with the rare books sorted by norm only a prefix has to be scored, and the result is provably the exact top 200. Measures how many users need rare books at all and how much extra work that is. | "Is cutting to 20k books acceptable?" The answer becomes exact, not just "almost the same" | `10_fast_scoring.py --methods bounded`, `topk.bounded_top_unseen` | **done** (15 Dec, solo Kaggle run): exact (overlap 1.0) and the fastest: 234 s for all users on the full data, 22× faster than Spark on the 28-core cluster, 18× faster than broadcast, 2.1× faster than popular-20k; ~1,400 rare books per user (0.06%) |
| 12 | **Diversity:** number of distinct books recommended (catalog coverage) per method | Restricting to popular books could make lists more uniform | `10_fast_scoring.py`, `11_analysis.py` (`distinct_books@10`) | **done**: distinct books in all top-10 lists, full data: popularity 71, popular-20k 6,652, broadcast/ALS 9,040, bounded 9,120, **graph 19,220** |
| 13 | **One full-data run alone** on Kaggle with the CPU model logged | Kaggle sessions differed 1.9× in speed | Kaggle notebook `beyond-ratings-bound` (same run as 11) | **done**: the solo run was also slow (training 2,942 s), so parallel notebooks are not the whole cause; Kaggle reports only "Intel Xeon @ 2.20GHz" |
| 14 | **Core-scaling curve:** the same 10% job on 1, 2 and 4 cores | The new scoring was not run on a cluster; this shows how it scales with cores for free | Kaggle notebook `beyond-ratings-cores`, after 13 (one notebook at a time) | **done** (16 Dec): 1 → 2 cores 1.4–1.9× faster, 2 → 4 cores no gain (Kaggle 4 vCPU are probably 2 physical cores with hyper-threading); bounded is the fastest exact method on every core count; memory grows with cores. RESULTS_KAGGLE.md "Core scaling" |
| 15 | Optional: significance + mix also for the tuned setting (rank 64, α = 1) | Only one ALS setting in the big comparisons | `11_analysis.py --rank 64 --alpha 1` (10% only, in the cores notebook) | **done** (16 Dec): rank 64, α 1 ALS still not significantly different from popularity on 10% test (Recall p = 0.07, MAP p = 0.74); its mix (λ 0.5) Recall 0.01224 / MAP 0.00770 vs rank-32 mix 0.01155 / 0.00770, for 2× the training time, so rank 32 stays |
| 16 | **Graph round 2 + series check** | Round 1 picked α 0.5 and history 50 at the edge of the grid; the graph's examples are mostly next-in-series books, so is the gain just series continuation? | `src/series_map.py` (book → series map from the metadata, run locally, shipped in the code dataset), `src/15_series.py` (share of targets and of each method's hits that continue a series; a plain series rule; the graph without its series books; graph + series fusion; paired tests), Kaggle notebook `beyond-ratings-graph2` | **done** (16 Dec). Series check (notebook `beyond-ratings-series`, full test): 11% of test books continue a started series; a plain series rule beats popularity, ALS and the mix (R 0.0197 / MAP 0.0165); the graph without any series books still beats popularity by +123% / +146% and keeps 78% of its hits, so the gain is not only series; graph + series rule (λ 0.3) R 0.0313 / MAP 0.0220 (+2.5% / +4.6%, p < 1e-14). Report table `tab_series.tex`. Round 2 best: α 0.35, β 0.5, history 50, decay 15, 400 neighbours, catalog 30k; validation MAP 0.0173 → 0.0210 (+21%); test 10% MAP +23%, full Recall 0.03056 / MAP 0.02100 (+2.6% / +6.2% over round 1), 1,094 s. The series steps failed in `graph2` (Kaggle unpacked book_series.csv.gz), fixed (`--graph-config`, .csv accepted) and rerun alone in notebook `beyond-ratings-series`. Searched: α 0.25–0.5 × β 0.5–0.7, history 20–75, decay 15/60, 400 neighbours, catalog 10k/30k; best on 10% and full test; series check on 10% validation/test and full test |

## Other steps before the final report

| # | Step | Status |
|---|---|---|
| 8 | Example recommendations with titles and genres (book metadata): `11_analysis.py --examples 5` on Kaggle (in the cores notebook) writes book ids, then `python report/examples.py results/examples_interactions_p10_test.json` adds titles locally | **done** (16 Dec): full-data test, 5 users, columns ALS / popularity / mix / graph: `results/examples_interactions_p100_test.md`, `report/generated/tab_examples.tex`. Users were picked by a mix hit, so the graph column looks weaker than it is |
| 9 | Final report: new tables and figures with `report/make_assets.py` (curve, significance, coverage, mix, cold start; the scoring table must use the mean of the 3 full-data runs, picked by `tag`/`repeat`), text about the fast scoring, the mix and the graph method | tables done 15 Dec (`tab_fast_scoring` with run means, `tab_curve`, `fig_curve`, `tab_mix`, `tab_coverage`, macros); text to do |
| 10 | Optional: one short cluster session (e.g. a teammate's Google Cloud trial) to run popular-candidate scoring on a cluster too | open, only if free |

## Done

- Behavior weights: tuned on the validation period on Colab; none helped (see `RESULTS_KAGGLE.md`).
- Fast scoring (broadcast and popular candidates) on 10% and full data; tuning grid rank × α.
- LSH: not needed at this scale (stopped on Colab).
