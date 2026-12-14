# Next steps toward the final report

This is the working to-do list, kept up to date as things finish. Results go to `results/` (Kaggle runs:
`metrics_kaggle.jsonl`, local runs: `metrics.jsonl`) and are summarized in `results/RESULTS_KAGGLE.md`.

**Main claim to support:** once the scoring step stops using Spark's built-in method, one 4-core machine
recommends for all 291k users faster than the 28-core cluster, with the same accuracy. Each step below either
makes that claim more solid or fills a gap from the proposal.

## Kaggle and local analyses (free)

| # | Step | Why | Script / where | Status |
|---|---|---|---|---|
| 1 | **Repeats of the full-data run** (2 more, 3 in total) | The Kaggle numbers are single runs; the report needs mean ± sd | `10_fast_scoring.py --pct 100`, Kaggle notebook `beyond-ratings-repeats` | to do |
| 2 | **Data-size curve** 10 / 25 / 50 / 100% with fast scoring, 3 runs per size | The proposal promised runtime curves over the nested samples; 50% was never run | `10_fast_scoring.py`, Kaggle notebook `beyond-ratings-curve` (50% split derived from the full split) | to do |
| 3 | **Significance test** ALS vs popularity | ALS and popularity are close; the report needs to say whether the difference is real | `11_analysis.py` (paired per-user test + bootstrap CI), Kaggle notebook `beyond-ratings-analysis` | to do |
| 4 | **Why the popular list loses nothing** | Show what share of ALS's top 10 and of the test books lies in the top N recent books, for several N | `11_analysis.py` (coverage) | to do |
| 5 | **ALS + popularity mix** | May beat both; the weight is tuned on the validation period, then tested once | `11_analysis.py` (weighted rank fusion) | to do |
| 6 | **Cold-start users** | Promised in the proposal: users with no history get popularity, reported separately | `12_cold_start.py`, local (small job on the raw Parquet) | to do |
| 7 | **Graph method: random walk RP3β** (after 1–6) | A second model that uses the user–book graph directly, with no training. Kept cheap by the same idea as the fast scoring: walk only toward the popular 20k books and use each user's most recent ~200 books, so the book–book matrix is 20k × 20k (~1.6 GB) on one machine. β (popularity penalty) and α are tuned on the validation period, then tested once against ALS and popularity, with the same significance test. | new script `13_graph_rp3b.py`, Kaggle notebook | to do |

## Other steps before the final report

| # | Step | Status |
|---|---|---|
| 8 | Example recommendations with titles and genres (book metadata) | to do |
| 9 | Final report: new tables and figures with `report/make_assets.py`, text about the fast scoring and the graph method | to do |
| 10 | Optional: one short cluster session (e.g. a teammate's Google Cloud trial) to run popular-candidate scoring on a cluster too | open, only if free |

## Done

- Behavior weights: tuned on the validation period on Colab; none helped (see `RESULTS_KAGGLE.md`).
- Fast scoring (broadcast and popular candidates) on 10% and full data; tuning grid rank × α.
- LSH: not needed at this scale (stopped on Colab).
