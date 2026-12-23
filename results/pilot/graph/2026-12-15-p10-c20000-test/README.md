# Frozen-parameter RP3beta test — completed

Source: user-supplied graph_rp3b_test_outputs.zip. Original archive is retained under results/archives/; its seven files are retained in kaggle_original/ (graph_test.log renamed to graph_test_log.txt).

Validation run f66085e0-7fa8-415a-b3c7-54437e114a28 selected alpha=0.5, beta=0.6. Selection was frozen and matched exactly for this single test setting. Graph rebuilt from p10 train before 1 September; all 28,725 eligible warm-start test users were evaluated. No test tuning grid.

Raw graph Recall/MAP: 0.01569493 / 0.01080445. Graph+popularity fallback: 0.01570963 / 0.01080971. Popularity on the same users: 0.01004603 / 0.00607127. All final lists have ten recommendations; 173 users need fallback. Candidate catalog covers 49.7716% of targets.

Paired mean difference (graph+fallback minus popularity): Recall 0.00566360, 95% bootstrap CI [0.00456149, 0.00675967]; MAP 0.00473843, CI [0.00399614, 0.00548831]. Both intervals exclude zero. All four raw/fallback metric intervals were recomputed from the CSV with 2000 paired user resamples, seed 42. This is conditional on this fixed graph and p10 test cohort; it is not a p-value, a retraining-variance estimate, or a full-data result.

Stage durations: graph preprocessing 165.13 s, similarity build 9.07 s, evaluation 57.28 s. These are not directly interchangeable with earlier ALS scoring timings; memory/warmup/protocol differ.

Direct paired ALS-versus-graph comparison is still pending; historical aggregate ALS rows alone do not provide paired per-user differences. Do not tune new parameters using these test results.
