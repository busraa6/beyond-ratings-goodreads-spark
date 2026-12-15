# Same-model verification pilot — completed on Kaggle

Source: the user's pasted Kaggle output, received 15 December 2026. Timestamps are preserved exactly as emitted by the runtime; its timezone was not recorded. The `.log` here is the supplied pasted output, not a separately downloaded original Kaggle log.

- Run ID: `623e34ac-3e40-4f73-9332-6b143764f8d6`.
- Input counts match the recorded interactions p10 split: 22,123,742 train rows, 435,805 test pairs, 28,725 eligible users.
- One ALS model: rank 32, alpha 10, reg 0.1, 10 iterations, 10 blocks, seed 42.
- Deterministic audit sample: 100 users; catalog: 1,392,642 books.
- Ordered Spark/Broadcast recommendations match for **100/100 users**; overlap = **1.0**.
- Coverage failures: 0; Spark coverage failures: 0; previously seen recommendations: 0.
- Recall@10 = 0.01534 and MAP@10 = 0.00633 for both methods on this sample.
- Training/materialization stage: 547.07 seconds, on `local[2]`.
- Java 21.0.12.1; Python 3.13.18; Spark 3.5.5; NumPy 2.1.3; one BLAS thread.
- Exit code 0 in the supplied log.

Scope: correctness audit of this model and sampled users, **not** a new full-population accuracy result or a speed benchmark. No sampled user required expansion beyond 200 candidates, so this real-data run did not exercise the adaptive retry branch. Synthetic tests cover heavy seen histories separately.

`metrics_verification.jsonl` contains the three complete JSON records extracted from the supplied log. `report_from_log.json` is its final verification record. The executed main script and scoring helper were preserved after checking their SHA-256 against the log. The analysis helper is retained alongside them; its hash was not included in the supplied log.

The original output ZIP was received and verified on 15 December. `kaggle_original/` preserves its seven files (only verification.log was renamed to verification_log.txt). All 100 user records, the code manifest, paired bootstrap intervals and candidate coverage were independently checked. `archive_validation.json` records provenance. The pilot confidence intervals include zero for both ALS-minus-popularity metrics. Popular-20k covers 981/1000 exact recommendations and 731/1394 heldout targets; five users have exact items outside the candidate catalog. These are small-sample results, not proof of no quality loss or full-population significance.

This code/review preparation used OpenAI Codex. Authors should retain only verified material and update the project AI acknowledgement for any retained contributions.
