# Restricted RP3beta validation pilot

Source: user-supplied pasted Kaggle log, received 15 December 2026. Runtime timestamps retained as emitted. Exit code 0; 14 complete JSON records recovered. Script and graph-core hashes match the checked-in snapshots.

Data: interactions p10; train before 1 July 2017, July–August validation, 1,000 evaluation users; 2,000 recent popular books, last 200 distinct train books per user, 100 outgoing item neighbours. The sparse user matrix has 876,145 indexed rows because IDs retain their original range; this is NOT evidence of training on every full-data user. The restricted graph contains 2,351,813 edges.

Best of six validation settings: alpha=1, beta=0.6. Graph Recall@10=0.0150855, MAP@10=0.0131924; popularity on the same users: 0.0124465 / 0.00835637. This is tuning-sample performance, not heldout-test superiority or a direct ALS comparison. Targets outside the 2k catalog remain in the denominators; catalog coverage is 23.784% of validation targets. 26 users need popularity fallback for ten results.

Graph preparation: 176.86 s. Each similarity build: 1.45–1.57 s; each evaluation: 0.74–0.96 s. Keep preprocessing separate from the similarity timings. No controlled repeat or whole-data claim.

The original graph_rp3b_outputs.zip has now been supplied. Its six files are preserved under kaggle_original/ (graph.log renamed to graph_log.txt). The 1000 user rows reproduce the chosen model means, coverage and fallback count; selection, source hashes and the previous pasted log agree. See archive_validation.json.
