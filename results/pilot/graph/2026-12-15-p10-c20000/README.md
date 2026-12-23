# RP3beta 20k validation — completed

Source: user-supplied graph_rp3b_outputs (1).zip, received 15 December 2026. Runtime timestamps are preserved as emitted. Six original files are retained in kaggle_original/; graph.log was renamed graph_log.txt without changing bytes. Code hashes and all selected-model user means/coverage match.

Data: interactions p10, training before 1 July, July–August validation; 20,000 candidate books, last 200 distinct train books per user, 100 neighbours, all 30,029 eligible validation users. This is not the 100% dataset.

Best of six grid settings: alpha=0.5, beta=0.6. Raw graph Recall/MAP: 0.0167735 / 0.0123550. Graph+popularity: 0.0168017 / 0.0123666. Popularity on exactly these users: 0.0122160 / 0.00813908. 163 users need fallback; all final lists contain ten items. Catalog covers 49.5798% of heldout targets.

Preparation 168.69 s; per-grid similarity construction 8.63–8.86 s, evaluation 33.01–64.81 s. Keep preprocessing, tuning cost and scoring scope separate from earlier ALS timings.

Parameters were selected on these validation results. Gains are descriptive, not heldout-test superiority or significance. The next notebook freezes the archived selection and runs a separate test evaluation; it does not run another tuning grid.
