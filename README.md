# Beyond Ratings: Scalable Book Recommendation from Goodreads Reading Behavior with Apache Spark

Term project for YZV411E Big Data Analytics, Istanbul Technical University, Fall 2026, by Sude Dilay Tunç, Büşra Şahin and
Gonca Kaplan.

This project predicts which books a Goodreads user will put on their shelf next. It uses 228.6 million shelf additions by
876 thousand users to 2.36 million books, and runs the complete way from the raw file to top-10 lists with PySpark. Two
questions guided the work: which model predicts the next books best, and which steps become slow at this size and how can
they be made faster?

![Shelf additions over time, coverage of popular books, and graph tuning](results/overview.png)

## Contents

1. [Results](#results)
2. [How it works](#how-it-works)
3. [Repository layout](#repository-layout)
4. [Setup](#setup)
5. [Getting the data](#getting-the-data)
6. [Quick test](#quick-test)
7. [Running the experiments](#running-the-experiments)
8. [Notebooks of our runs](#notebooks-of-our-runs)
9. [Reading the measurements](#reading-the-measurements)

## Results

All models are trained on the additions before 1 September 2017 and tested on what 291,641 users added in the following two
months. Every user gets ten books that are not on the shelf yet.

| Method (full data) | Recall@10 | MAP@10 | Different books recommended |
|---|---|---|---|
| Popularity, last 62 days | 0.0094 | 0.0054 | 71 |
| ALS for implicit feedback, rank 32 | 0.0085 | 0.0058 | 9,040 |
| ALS and popularity, rank fusion | 0.0113 | 0.0074 | 187 |
| Graph random walk (RP3β) | 0.0306 | 0.0210 | 26,914 |
| Graph and series rule, rank fusion | 0.0313 | 0.0220 | 26,870 |

The graph method is clearly the best single model. Its advantage is not only that it finds the next volume of a series: when
all series books are removed from its lists, it still reaches 2.5 times the MAP@10 of popularity. Our original idea, giving
more weight in ALS to books that were read, rated highly or reviewed, lowered the validation MAP@10 by 4 to 9%.

The table below shows the time needed to produce and evaluate the top-10 lists of a trained ALS model. Each column was measured in
one session on one Kaggle machine (4 vCPU, 30 GB).

| Method | 10% of the users | 25% of the users | All users | Same lists as scoring every book |
|---|---|---|---|---|
| Spark's built-in method | 1,956 s | 6,726 s | not measured | yes |
| Broadcast, every book scored | 273 s | 873 s | 4,102 s | yes |
| Only the 20,000 most popular books | 63 s | 132 s | 492 s | almost: 98.5% of the books are the same (all users) |
| Bounded scoring | 36 s | 71 s | 234 s | yes |

Bounded scoring returns the same lists as Spark's built-in method, 55 times faster on the 10% sample and 95 times faster on the 25%
sample. In another single
session with the full data, ALS training and bounded scoring took 3,188 s together, and the complete graph method took 1,167 s.

Times always depend on the machine. The same Kaggle job varied by up to 2 times between sessions, so only numbers from the
same session should be compared.

## How it works

The raw data is one gzip-compressed JSON file. Spark can read such a file only with a single task, so the first script reads it once
and writes it as Parquet: typed columns, integer IDs, and one folder per year. After that, every query runs in parallel and
reads only the columns it needs. On the same laptop, a two-column aggregation over the full data fell from 260 s to 1.7 s.

The data is then split by time. Settings are chosen on a validation period inside the training data (July and August 2017), and the
test period is used only for the final numbers. `--pct` selects nested samples of 10, 25, 50 or 100% of the users.

After ALS is trained, a recommendation means finding the books with the largest inner product with the user's vector. Spark's
built-in method scores every user against every book and shuffles partial lists between tasks. [`src/topk.py`](src/topk.py) contains two
replacements. Broadcast scoring sends the book vectors once to every worker, so each task can finish its users alone. Bounded scoring also
avoids most of the computation. It first scores the 20,000 books that were added most in the last 62 days and remembers the user's tenth-best score, s₁₀.
By the Cauchy–Schwarz inequality, the score of any other book is at most ‖u‖·‖v‖, the product of the two vector lengths. A
book whose limit is not above s₁₀ cannot enter the list, so it is skipped without computing its score. The remaining
books are sorted by length, which means that one comparison rules out all shorter books at once. The result is exactly the
same as scoring every book; [`tests/test_bounded_topk.py`](tests/test_bounded_topk.py) checks this against a brute-force search.

The graph method ([`src/graph.py`](src/graph.py)) connects users and books and walks from a user to a recently shelved book, to another
reader of that book, and to another book of that reader. Books that are reached often are recommended, with a penalty for books that are
popular anyway. The last two steps are the same for everyone, so they are stored as one sparse book-to-book matrix.

## Repository layout

```
src/            the pipeline; numbered scripts are the steps, the other files are shared modules
tests/          unit tests, no Spark or data needed
notebooks/      supplementary_results.ipynb: all tables and tests, read from results/
                kaggle_runs/: the 16 experiment runs on Kaggle, with their output
                graph_pilot/: the first graph experiments and the scoring audit, with their output
                colab_behavior_weights.ipynb: the ALS weight tuning on Colab, with its output
results/        measurements, one JSON line per run
cluster/        Google Cloud Dataproc: setup, job submission, scaling campaigns
kaggle/         runner that starts the experiments on Kaggle
environment.yml the conda environment
```

| Script in `src/` | What it does |
|---|---|
| `00_fetch_raw.py` | Downloads the raw files into a cloud bucket (Dataproc only) |
| `01_convert_to_parquet.py` | Converts gzip JSON to Parquet |
| `02_benchmark_read.py` | Compares reading gzip and Parquet |
| `03_eda.py`, `03b_eda_report.py` | Exploratory analysis with Spark SQL, tables and figures |
| `04_split_and_popularity.py` | Time split, user samples and the popularity baseline |
| `05_als.py` | ALS with Spark's built-in scoring |
| `06_tune_als.py` | ALS tuning on the validation period, including the behavior weights |
| `07_shortlist_check.py`, `08_verify_data.py` | Checks of the candidate lists and of the converted data |
| `09_lsh.py` | Approximate search with locality-sensitive hashing (tried and dropped) |
| `10_fast_scoring.py`, `10b_verify_scoring.py` | Broadcast, popular and bounded scoring, and an audit against Spark's lists |
| `11_analysis.py` | Coverage, rank fusion and paired significance tests |
| `12_cold_start.py` | Users without any earlier addition |
| `13_graph_rp3b.py` | The first graph pilot on the 10% sample |
| `14_graph.py` | Graph method: tuning and full-data runs |
| `15_series.py`, `series_map.py` | How many recommendations continue a book series |
| `16_explain.py`, `17_example_titles.py` | Example users, with the reasons and the titles |

## Setup

You need [conda](https://conda-forge.org/download/) on Linux, macOS or Windows with WSL. The environment contains Python 3.11, Java 17
and PySpark 3.5.5. Run all commands from the main folder of the repository.

```bash
git clone https://github.com/busraa6/beyond-ratings-goodreads-spark.git
cd beyond-ratings-goodreads-spark
conda env create -f environment.yml
conda activate bda
```

## Getting the data

We use the [UCSD Goodreads dataset](https://cseweb.ucsd.edu/~jmcauley/datasets/goodreads.html). It is for academic use only and must not be
redistributed, so it is not part of this repository. The scripts look for the files in `data/`. To use another folder, set
the environment variable `GOODREADS_DATA`.

```bash
mkdir -p data
URL=https://mcauleylab.ucsd.edu/public_datasets/gdrive/goodreads

# needed for every run: the ID maps (73 MB)
curl -o data/user_id_map.csv $URL/user_id_map.csv
curl -o data/book_id_map.csv $URL/book_id_map.csv

# for the quick test: the poetry subset (152 MB)
curl -o data/goodreads_interactions_poetry.json.gz $URL/byGenre/goodreads_interactions_poetry.json.gz

# for the real experiments: all interactions (11.5 GB)
curl -o data/goodreads_interactions_dedup.json.gz $URL/goodreads_interactions_dedup.json.gz
```

Only the series check and the example titles need book metadata. The files are `goodreads_books.json.gz` (2.1 GB),
`goodreads_book_series.json.gz`, `goodreads_book_authors.json.gz` and `goodreads_book_genres_initial.json.gz`, at the same address.

Please cite the authors of the data if you use it:

- M. Wan and J. McAuley, "Item recommendation on monotonic behavior chains," RecSys 2018.
- M. Wan, R. Misra, N. Nakashole, and J. McAuley, "Fine-grained spoiler detection from large-scale review corpora," ACL 2019.

## Quick test

These commands run the pipeline on the poetry subset with 4 GB of memory for Spark. They show that everything works; the
results above come from the full data.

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

The Parquet files go to `data/parquet/`, and every run adds a line with its time, settings and scores to `results/metrics_test.jsonl`.
The unit tests run in a few seconds:

```bash
for t in tests/test_*.py; do python "$t"; done
```

## Running the experiments

The commands below use the full data. We ran them on machines with 24 to 30 GB of memory and `SPARK_DRIVER_MEM=18g` or more.
Smaller samples need less: `--pct 10` ran on a 24 GB laptop. Random seeds are fixed.

```bash
# conversion, reading benchmark and exploratory analysis
python src/01_convert_to_parquet.py
python src/02_benchmark_read.py
python src/03_eda.py && python src/03b_eda_report.py

# time split and popularity baseline, once per sample size
python src/04_split_and_popularity.py --pct 10
python src/04_split_and_popularity.py --pct 100

# ALS tuning: rank and alpha, then the behavior weights (read, rating, review)
python src/06_tune_als.py --pct 10 --ranks 16,32,64 --alphas 1,5,10,40
python src/06_tune_als.py --pct 10 --ranks 32 --alphas 10 --weights "0,0,0;1,1,1;1,3,3;0,2,4"

# scoring methods next to each other on the same trained model
python src/10_fast_scoring.py --pct 10 --rank 32 --alpha 10 --methods broadcast,popular,bounded,spark --catalog-sizes 20000
python src/10_fast_scoring.py --pct 100 --rank 32 --alpha 10 --methods broadcast,popular,bounded --catalog-sizes 20000

# fusion weight on validation, then coverage, fusion and significance tests on the test set
python src/11_analysis.py --pct 10 --mode validation
python src/11_analysis.py --pct 100 --mode test --lambda-from-validation

# final graph setting on the full data (leave out the options and use --mode validation to tune it again)
python src/14_graph.py --pct 100 --mode test --alphas 0.35 --betas 0.5 --history 50 --neighbours 400 \
    --catalog-size 30000 --decay 15 --start all

# cold-start users
python src/12_cold_start.py --pct-list 100
```

The runs behind our results are listed with all their options as profiles in [`kaggle/run_kaggle.py`](kaggle/run_kaggle.py). The
cluster runs are described in [`cluster/README.md`](cluster/README.md).

## Notebooks of our runs

The notebooks in [`notebooks/kaggle_runs/`](notebooks/kaggle_runs) contain the scripts exactly as they ran on Kaggle, together with the
log of the run. They all use the same runner with a different list of jobs.

| Notebook | Experiment |
|---|---|
| `01_als_tuning` | ALS tuning, rank and alpha |
| `02_scoring_methods_10pct` | First comparison of the scoring methods |
| `03_full_data_scoring`, `05_full_data_repeats` | ALS training and scoring on the full data, three runs |
| `04_data_size_curve` | Scoring time on 10, 25 and 50% of the users |
| `06_fusion_coverage_significance` | Rank fusion, coverage of popular books, significance tests |
| `07_bounded_scoring` | Exact scoring with the Cauchy–Schwarz bound |
| `08_core_scaling` | The same job on 1, 2 and 4 cores |
| `09_graph_tuning_round1`, `10_graph_tuning_round2` | Graph method, tuning and test |
| `11_series_check` | Recommendations that continue a series |
| `12_explained_examples`, `13_explained_examples_selected` | Why the graph recommends a book, for real users |
| `14_same_session_10pct`, `15_same_session_25pct` | All scoring methods in one session, including Spark's |
| `16_same_session_full_data` | ALS and the graph method in one session on the full data |

## Reading the measurements

Each script appends one JSON line per run to a file in `results/`, with the time, the machine, the settings, the memory peak and the
scores. `metrics.jsonl` holds the laptop and Dataproc runs, `metrics_kaggle.jsonl` the Kaggle runs and `metrics_colab.jsonl` the
weight tuning. [`notebooks/supplementary_results.ipynb`](notebooks/supplementary_results.ipynb) turns them into tables and also contains all tuning
grids and significance tests. It needs neither Spark nor the raw data.
