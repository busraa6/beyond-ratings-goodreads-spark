# Beyond Ratings: Scalable Book Recommendation from Goodreads Reading Behavior with Apache Spark

Term project for YZV411E Big Data Analytics, Istanbul Technical University, Fall 2026.
**Authors:** Sude Dilay Tunç, Büşra Şahin, Gonca Kaplan (equal co-authors).

We predict which books a Goodreads user will shelve next, from 228.6 million shelf additions by 876 thousand users
to 2.36 million books, and we measure where the time goes at this scale.

- **Final report (4 pages):** [report/final_report.pdf](report/final_report.pdf)
- **Extra tables and tests:** [notebooks/supplementary_results.ipynb](notebooks/supplementary_results.ipynb)

## Main results

![Scoring time, coverage of popular books, and graph tuning](report/generated/fig_results.png)

| Full test set, 291,641 users | Recall@10 | MAP@10 | Time on one 4-vCPU machine |
|---|---|---|---|
| Popularity (last 62 days) | 0.0094 | 0.0054 | – |
| Implicit ALS (rank 32, α = 10) | 0.0085 | 0.0058 | 3,176 s (training + exact scoring) |
| ALS + popularity (rank fusion) | 0.0113 | 0.0074 | – |
| **Graph random walk (RP3β)** | **0.0306** | **0.0210** | **1,094 s** |

- **Scoring was the bottleneck, not training.** Spark's built-in top-10 scoring takes 5,084 s on a 28-vCPU Dataproc
  cluster. Our bounded scoring returns the same exact lists in **234 s** on 4 vCPUs.
- **The proposed behavior weights did not help.** Weighting ALS by read, rating and review signals lowered
  validation MAP@10 by 4–9%.
- **The graph method is the best model,** and not only because it finds the next volume of a series: without any series
  book in its lists it still has 2.5× the MAP@10 of popularity.

## Repository layout

| Folder | Content |
|---|---|
| [`src/`](src) | The pipeline: numbered scripts are the steps, the others are shared modules |
| [`tests/`](tests) | Unit tests (no Spark or data needed) |
| [`notebooks/`](notebooks) | Supplementary results; Colab notebook for the behavior-weight tuning |
| [`report/`](report) | Final report (LaTeX, PDF) and the script that builds its figure and tables |
| [`results/`](results) | All measurements (one JSON line per run) and a [detailed write-up](results/README.md) |
| [`cluster/`](cluster) | Google Cloud Dataproc setup, job submission and the scaling campaigns |
| [`kaggle/`](kaggle) | Runner for the full-data experiments on Kaggle, and the pilot notebooks |
| [`docs/`](docs) | Project proposal and progress report |

## 1. Set up the environment

You need [conda](https://conda-forge.org/download/) on Linux, macOS or Windows with WSL. The environment has Python 3.11,
Java 17 and PySpark 3.5.5. Run all commands from the repository root.

```bash
conda env create -f environment.yml
conda activate bda
```

## 2. Get the data

The data is the [UCSD Goodreads dataset](https://cseweb.ucsd.edu/~jmcauley/datasets/goodreads.html) (Wan and McAuley, 2018;
Wan et al., 2019). It may be used for academic purposes only and must not be redistributed, so it is **not** in this
repository. The scripts look for it in `data/`; set `GOODREADS_DATA` to use another folder.

```bash
mkdir -p data
URL=https://mcauleylab.ucsd.edu/public_datasets/gdrive/goodreads

# needed for every run (ID maps)
curl -o data/user_id_map.csv $URL/user_id_map.csv
curl -o data/book_id_map.csv $URL/book_id_map.csv

# small test: the poetry subset (150 MB)
curl -o data/goodreads_interactions_poetry.json.gz $URL/byGenre/goodreads_interactions_poetry.json.gz

# full data (11.5 GB)
curl -o data/goodreads_interactions_dedup.json.gz $URL/goodreads_interactions_dedup.json.gz
```

Only the series check and the example lists need book metadata: `goodreads_books.json.gz`, `goodreads_book_series.json.gz`,
`goodreads_book_authors.json.gz` and `goodreads_book_genres_initial.json.gz`, from the same address.

## 3. Quick test on the poetry subset

This runs the whole pipeline in local mode with 4 GB of driver memory. It only shows that the code works: every
number in the report comes from the full interaction data.

```bash
export SPARK_DRIVER_MEM=4g METRICS_FILE=metrics_test.jsonl

python src/01_convert_to_parquet.py --input goodreads_interactions_poetry.json.gz --name poetry
python src/04_split_and_popularity.py --name poetry --pct 100
python src/05_als.py --name poetry --pct 100 --rank 8 --iters 2 --blocks 4
python src/10_fast_scoring.py --name poetry --pct 100 --rank 8 --iters 2 --alpha 10 --blocks 4 \
    --methods broadcast,popular,bounded --catalog-sizes 2000
python src/14_graph.py --name poetry --pct 100 --mode validation --alphas 0.5 --betas 0.5 --search '' \
    --history 50 --catalog-size 2000
```

Parquet files go to `data/parquet/`. Each run appends its time, settings and scores to `results/$METRICS_FILE`; without that
variable it is `results/metrics.jsonl`, the file with our own laptop and cluster measurements.

Unit tests:

```bash
for t in tests/test_*.py; do python "$t"; done
```

## 4. Reproduce the experiments

Use `--pct 10`, `25`, `50` or `100` to choose the user sample. For the full data we used machines with
24–30 GB of RAM and `SPARK_DRIVER_MEM=18g` or more; the 10% sample ran on a 24 GB laptop.

| Experiment | Command |
|---|---|
| Convert the full data to Parquet | `python src/01_convert_to_parquet.py` |
| Reading benchmark, gzip against Parquet | `python src/02_benchmark_read.py` |
| Exploratory analysis | `python src/03_eda.py`, then `python src/03b_eda_report.py` |
| Time split and popularity baseline | `python src/04_split_and_popularity.py --pct 100` |
| ALS with Spark's built-in scoring | `python src/05_als.py --pct 10` |
| ALS tuning (rank × α) | `python src/06_tune_als.py --pct 10 --ranks 16,32,64 --alphas 1,5,10,40` |
| Behavior weights | `python src/06_tune_als.py --pct 10 --ranks 32 --alphas 10 --weights "0,0,0;1,1,1;1,3,3;0,2,4"` |
| Broadcast, popular and bounded scoring | `python src/10_fast_scoring.py --pct 100 --rank 32 --alpha 10 --methods broadcast,popular,bounded --catalog-sizes 20000` |
| Cold-start users | `python src/12_cold_start.py --pct-list 100` |
| Graph tuning, then test | `python src/14_graph.py --pct 10 --mode validation`, then `python src/14_graph.py --pct 100 --mode test --from-validation` |
| Fusion, coverage and significance tests | `python src/11_analysis.py` (validation, then test) |
| Series check | `python src/series_map.py`, then `python src/15_series.py` |

The exact argument lists of every full-data run, including the second round of graph tuning, are the profiles in
[`kaggle/run_kaggle.py`](kaggle/run_kaggle.py). Dataproc runs are described in [`cluster/README.md`](cluster/README.md).
Seeds are fixed (42), but times depend on the machine: the same Kaggle job varied by up to 2× between sessions.

## 5. Build the report

The figure and tables are generated from `results/*.jsonl`. The PDF needs [Tectonic](https://tectonic-typesetting.github.io)
or any LaTeX installation with `IEEEtran`.

```bash
python report/make_assets.py
cd report && tectonic -X compile final_report.tex
```

## Data references

- M. Wan and J. McAuley, "Item recommendation on monotonic behavior chains," RecSys 2018.
- M. Wan, R. Misra, N. Nakashole, and J. McAuley, "Fine-grained spoiler detection from large-scale review corpora," ACL 2019.
