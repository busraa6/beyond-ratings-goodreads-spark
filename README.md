# Beyond Ratings: Scalable Book Recommendation from Goodreads Reading Behavior with Apache Spark

YZV411E Big Data Analytics term project, Istanbul Technical University, Fall 2026.

**Authors:** Sude Dilay Tunç, Büşra Şahin, Gonca Kaplan (equal co-authors).

We predict which books a Goodreads user will shelve next (228.6M shelf additions, 876K users, 2.36M books) with
Apache Spark, and measure where the time goes on this scale.

## Results in short

| Full test set, 291,641 users | Recall@10 | MAP@10 | Time on one 4-vCPU machine |
|---|---|---|---|
| Popularity (last 62 days) | 0.0094 | 0.0054 | – |
| Implicit ALS (rank 32, α 10) | 0.0085 | 0.0058 | ~3,200 s (training + exact scoring) |
| ALS + popularity (rank fusion) | 0.0113 | 0.0074 | + 94 s |
| **Graph random walk RP3β** | **0.0306** | **0.0210** | **1,094 s** |

- **Scoring was the bottleneck, not training.** Exact top-10 for all users: 5,084 s on a 28-core Dataproc cluster
  with Spark's built-in method, **234 s** on one 4-vCPU machine with our bounded scoring (broadcast + Cauchy–Schwarz
  bound), with identical results.
- **Read / rating / review weights did not help ALS** (the proposal's idea): all weightings were 4–9% below plain ALS.
- **The graph method is the best model:** 3.3× the recall of popularity, 3.6× the MAP of ALS, and ~3× faster than ALS.
  Its gain is not only "next book of a series": without series books it still beats popularity by +123% recall.

## Documents

| Document | Content |
|---|---|
| Presentation guide, Turkish: [Markdown](YZV411E_code/docs/SUNUM_REHBERI.md), [PDF](YZV411E_code/docs/SUNUM_REHBERI.pdf) | Problem, data and Parquet layout, every method explained, every step with numbers, a real reader explained, challenges, Q&A |
| Presentation guide, English: [Markdown](YZV411E_code/docs/PRESENTATION_GUIDE.md), [PDF](YZV411E_code/docs/PRESENTATION_GUIDE.pdf) | The same in English |
| [All result tables](YZV411E_code/results/RESULTS_KAGGLE.md) | Fast scoring, scaling, significance, mix, graph, series check, cold start |
| [Project summary (Turkish)](YZV411E_code/Goodreads_Proje_Ozeti.md) | Experiment log E1–E12 |
| [Progress report](YZV411E_code/report/progress_report.pdf) | Submitted 1 December |
| [Proposal](YZV411E___Big_Data_Analytics_Project_Proposal_Beyond_Ratings__Scalable_Book_Recommendation_from_Goodreads_Reading_Behavior_with_Apache_Spark.pdf) | October |
| [Graph pilot evidence](YZV411E_code/EXPERIMENTS.md) | Gonca's 10% graph pilot and scoring audit, original outputs with checksums |
| [Remaining work](YZV411E_code/NEXT_STEPS.md) | Final to-do list |

## Layout

| Path | Content |
|---|---|
| `YZV411E_code/src/` | Pipeline scripts, numbered in order: download (00), gzip → Parquet (01), read benchmark (02), EDA (03), split + popularity (04), ALS (05), tuning (06), shortlist check (07), LSH (09), fast scoring (10), significance / mix (11), cold start (12), graph pilot (13), graph at full scale (14), series check (15), explained examples (16); shared modules `common.py`, `evaluation.py`, `topk.py`, `graph.py`, `series_map.py`; Dataproc scripts `dataproc.sh`, `e6*.sh` |
| `YZV411E_code/kaggle/` | Runner for Kaggle CPU notebooks (`run_kaggle.py`, `push.sh`) and Gonca's pilot notebooks |
| `YZV411E_code/colab/` | Colab notebook (behaviour-weight runs) |
| `YZV411E_code/results/` | Raw measurements (`metrics*.jsonl`, one JSON line per run), EDA, graph pilot outputs, result tables |
| `YZV411E_code/report/` | Report LaTeX; `make_assets.py` builds its tables from the measurements; figure scripts for the guides |
| `YZV411E_code/docs/` | Presentation guides and their figures; `archive/` holds dated working notes |
| `YZV411E_code/tests/` | Unit tests (graph core, scoring checks, statistics) |

## Data (not in this repository)

The raw data is only used for the course and is not committed. Download from the
[UCSD Goodreads page](https://cseweb.ucsd.edu/~jmcauley/datasets/goodreads.html):

- `goodreads_interactions_dedup.json.gz` (11.5 GB, the only interaction file with dates; the main input)
- `user_id_map.csv`, `book_id_map.csv` (text ID → integer ID)
- optional: `goodreads_books.json.gz`, `goodreads_book_authors.json.gz` (titles for example recommendations and the
  series map)

Put them in one folder and point `GOODREADS_DATA` to it (see [KURULUM.md](YZV411E_code/KURULUM.md)).

## Running

```bash
conda env create -f YZV411E_code/environment.yml && conda activate bda   # Python 3.11, Java 17, PySpark 3.5.5
cd YZV411E_code
python src/01_convert_to_parquet.py                       # once: gzip JSON -> Parquet
python src/04_split_and_popularity.py --pct 10            # time split + popularity baseline
python src/10_fast_scoring.py --pct 10 --rank 32 --alpha 10 --methods bounded --catalog-sizes 20000
                                                          # ALS with exact bounded top-10 scoring
python src/14_graph.py --pct 10 --mode validation         # graph method, tuned on the validation period
```

The full-data runs were done on Kaggle CPU notebooks: `bash kaggle/push.sh <profile>` (profiles in
`kaggle/run_kaggle.py`).
