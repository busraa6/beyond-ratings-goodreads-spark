# Beyond Ratings: Scalable Book Recommendation from Goodreads Reading Behavior with Apache Spark

YZV411E Big Data Analytics term project (Istanbul Technical University).
Team: Sude Dilay Tunç, Büşra Şahin, Gonca Kaplan.

We predict which books a Goodreads user will shelve next (228.6M interactions, 876K users, 2.36M books),
compare implicit ALS with and without read / rating / review weights against a popularity baseline, and
measure how Spark (Parquet, distributed ALS on Dataproc, approximate top-K with LSH) changes runtime and memory.

## Current checkpoint (15 December 2026)

See [CURRENT_STATUS.md](YZV411E_code/CURRENT_STATUS.md) for completed pilots, result provenance and the next run.

- Same-model Spark/broadcast correctness audit: ordered top-10 agrees for 100/100 sampled users; original Kaggle outputs and reproduced user-level analysis are checked in.
- Restricted RP3beta graph pilot: 2,000 candidate books, 1,000 validation users, six settings completed. This is a validation pilot on the 10% user sample, not a full-data or heldout-test claim.
- The 20k graph validation grid is complete on all 30,029 eligible users in the p10 sample. Frozen choice: alpha=0.5, beta=0.6.
- The frozen graph test is complete on all 28,725 p10 warm-start test users. Parameters were selected on validation; graph/popularity paired bootstrap results are recorded.
- Experiment evidence: [EXPERIMENTS.md](YZV411E_code/EXPERIMENTS.md), including four original output ZIPs, checksums, run IDs and source snapshots.
- Team handoff: the user reports the remaining work is completed by a teammate. This branch delivers our verified pilots, graph test and original archives for integration; no duplicate experiments are needed. See CURRENT_STATUS.md for the verified scope.
- [Graph instructions](YZV411E_code/GRAPH_CALISTIRMA.md), [Kaggle results](YZV411E_code/results/RESULTS_KAGGLE.md).

## Documents
- Proposal: `YZV411E___Big_Data_Analytics_Project_Proposal_....pdf`
- Progress report (submitted 1 Dec): [`YZV411E_code/report/progress_report.pdf`](YZV411E_code/report/progress_report.pdf)
- Team brief in Turkish (glossary, results, remaining work): [`YZV411E_code/team_brief/team_brief.pdf`](YZV411E_code/team_brief/team_brief.pdf)
- Project summary in Turkish: [`YZV411E_code/Goodreads_Proje_Ozeti.md`](YZV411E_code/Goodreads_Proje_Ozeti.md)

## Layout
| Path | Content |
|---|---|
| `YZV411E_code/src/` | Pipeline: download (00), gzip→Parquet (01), read benchmark (02), EDA (03), split + popularity (04), ALS (05), tuning (06), shortlist check (07), Dataproc scripts (`dataproc.sh`, `e6*.sh`) |
| `YZV411E_code/results/` | `metrics.jsonl` (every timed run) and EDA tables/figures |
| `YZV411E_code/report/` | Progress report LaTeX; `make_assets.py` builds its tables and numbers from `metrics.jsonl` |
| `YZV411E_code/KURULUM.md` | Local setup steps (Turkish) |

## Data (not in this repository)
The raw data is only used for the course and is not committed. Download from the
[UCSD Goodreads page](https://cseweb.ucsd.edu/~jmcauley/datasets/goodreads.html):

- `goodreads_interactions_dedup.json.gz` (11.5 GB, the only interaction file with dates; this is the main input)
- `user_id_map.csv`, `book_id_map.csv` (text ID → integer ID)
- optional: `goodreads_books.json.gz`, `goodreads_book_genres_initial.json.gz` (metadata for example recommendations)

Put them in one folder and point `GOODREADS_DATA` to it (see `KURULUM.md`).

## Running
```bash
conda env create -f YZV411E_code/environment.yml && conda activate bda   # Python 3.11, Java 17, PySpark 3.5.5
cd YZV411E_code
python src/01_convert_to_parquet.py            # once: gzip JSON -> Parquet
python src/04_split_and_popularity.py --pct 10 # time split + popularity baseline
python src/05_als.py --pct 10                  # implicit ALS, exact scoring, Recall@10 / MAP@10
```
