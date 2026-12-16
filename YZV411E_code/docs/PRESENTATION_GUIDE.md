# Beyond Ratings: Presentation Preparation Guide

*YZV411E Big Data Analytics · Sude Dilay Tunç, Büşra Şahin, Gonca Kaplan · December 2026*

This guide is for the three of us, so that each of us knows **every detail** of the project in the same way before
the presentation. It covers what we proposed, what we did step by step, the numbers, the problems we hit and answers
to likely questions. Turkish version: [SUNUM_REHBERI.md](SUNUM_REHBERI.md).

- Every number comes from the measurement files `results/metrics*.jsonl`. All readable tables are in
  [results/RESULTS_KAGGLE.md](../results/RESULTS_KAGGLE.md).
- Figure code: `report/presentation_figures.py` and `report/explain_figures.py`.
- Presentation: 12 minutes of talk, 5 minutes of questions, 70% of the project grade. Graded on content, delivery,
  timing, Q&A, technical depth and quantitative results.

---

## 0. The project in one paragraph

We predict **the next book a Goodreads user will add to a shelf**. The data has 228.6 million shelf additions,
876 thousand users and 2.36 million books. In the proposal we planned distributed implicit ALS with Spark and an ALS
weighted by reading, rating and review signals. On the way we learned three things:

1. **The real bottleneck was scoring, not training.** Spark's built-in recommendation step took ~90% of the time.
   With our own scoring methods, recommending to all users dropped from 5,084 s on a 28-core cluster to **234 s** on
   one 4-core machine, with exactly the same result.
2. **Behaviour weights (read, rating, review) did not improve ALS,** and ALS barely beats popularity.
3. **A random walk on the user–book graph (RP3β) is the best model:** 3.3× the recall of popularity and 3.6× the MAP
   of ALS. It is also ~3× faster than ALS and needs no model training.

| | Popularity | ALS | **Graph (RP3β)** |
|---|---|---|---|
| Recall@10, full data | 0.0094 | 0.0085 | **0.0306** |
| MAP@10, full data | 0.0054 | 0.0058 | **0.0210** |
| End-to-end time, 4 vCPU | – | ~3,176 s | **1,094 s** |

![Pipeline](figures/fig_pipeline.png)

---

## 1. Problem

**Task:** from a user's shelf history up to 1 September 2017, predict the books they will add in the next two
months. Each user gets 10 recommendations, and we measure how many of them the user really added.

**Why it is hard**
- **The catalog is huge:** we pick 10 books out of 2.34 million. Random guessing almost never hits.
- **The data is very skewed (long tail):** the most popular 1% of books get 53% of all interactions. That makes
  "recommend the bestsellers to everyone" (popularity) a very strong baseline.
- **There are hardly any explicit ratings:** 54% of interactions have no rating. We only know "added to a shelf"
  (implicit feedback). Not adding a book does not mean disliking it.

**Why it is a big-data problem**
- The main file is 11.5 GB of gzip-compressed JSON. gzip cannot be split, so Spark reads it with **a single task**.
- Training and joins on 228 million rows hit memory and time limits on one machine. The laptop crashed on the full
  data with default memory.
- **Scoring** is the heaviest part: 291,641 test users × 2.34 million books = **6.8 × 10¹¹ scores**, each a
  32-dimensional dot product.

---

## 2. Dataset

**Source:** the UCSD Goodreads dataset (Wan & McAuley, RecSys 2018; Wan et al., ACL 2019), collected from public
shelves in 2017.

**Files we used**

| File | Size | Used for |
|---|---|---|
| `goodreads_interactions_dedup.json.gz` | 11.5 GB (gzip) | Main data; the only interaction file with dates |
| `book_id_map.csv`, `user_id_map.csv` | 38 + 35 MB | Text ids → the integer ids Spark ALS needs |
| `goodreads_books.json.gz` | 2.1 GB (gzip) | Title, author, series: only for example recommendations and the series map, not a model input |
| `goodreads_book_authors.json.gz`, `goodreads_book_genres_initial.json.gz` | 18 + 24 MB | Author names and genres in the examples |

**Fields of one interaction** (the Parquet schema we wrote)

| Field | Meaning | How we used it |
|---|---|---|
| `user_id`, `book_id` | Who, which book | Integer ids for ALS and the graph |
| `date_added` | When the book was shelved | Time split, recent books, popularity window |
| `is_read` | Read or not | Signal in weighted ALS |
| `rating` | 0–5 stars (0 = no rating) | Signal in weighted ALS (rating ≥ 4) |
| `is_reviewed` | Review written (derived from the review text, which was dropped) | Signal in weighted ALS |
| `date_updated`, `read_at` | Last update, read date | Leakage control: a signal counts only if `date_updated` is before the cutoff |

**Key numbers** ([EDA.md](../results/eda_interactions/EDA.md))

| | |
|---|---|
| Interactions (shelf additions) | 228,648,342 |
| Users / books | 876,145 / 2,360,650 |
| Read / rated / reviewed | 49.0% / 45.7% / 7.1% |
| Mean rating (rated only) | 3.94 |
| Last addition | 5 November 2017 |
| Additions in the test period (after 1 Sep) | 4,990,737 |
| Median interactions: user / book | 100 / 9 |
| Share of the most active 1%: users / books | 18.2% / **52.7%** |

**Four EDA findings for the talk**

![Additions per month](../results/eda_interactions/fig1_adds_per_month.png)

- Since 2012 there are ~3 million additions a month. **The read rate drops from 90% to 31%:** most recent
  additions are on the "to-read" shelf. This already suggested that `is_read` would be a weak signal for new
  additions (and the weights indeed did not help, see 5.4).

![Long tail](../results/eda_interactions/fig2_long_tail.png)

- **Long tail:** the most popular 1% of books receive 52.7% of interactions. This makes popularity strong and makes
  some ALS blocks very large (data skew).
- **54% unrated:** the reason we use implicit ALS instead of an explicit rating model.
- **Seasonality:** since 2013 January is the busiest month every year (new-year reading goals). Our test period
  (Sep–Oct) contains no January peak, so these are "normal" months.

---

## 3. What we proposed and what we did

**The proposal's plan**
1. Read the gzip JSON once, write Parquet partitioned by year, measure the read time.
2. Time split (cutoff 1 September 2017), Recall@10 and MAP@10.
3. Two baselines: popularity and plain implicit ALS.
4. **Our contribution:** ALS with confidence weights from reading, rating and review signals, chosen on a validation
   period.
5. Scaling: the same code on a laptop and on Dataproc clusters with different worker counts; runtime and speed-up
   plots.
6. After the interim report: speed up scoring with LSH.

**What actually happened**

| Plan | Status | What changed and why |
|---|---|---|
| Parquet conversion + read benchmark | ✅ Done | ~150× faster group-by |
| Time split, Recall/MAP, popularity | ✅ Done | As planned; added a validation period (Jul–Aug) and paired significance tests |
| Genre subset for prototyping | 🔄 Changed | Nested user samples instead (10% ⊂ 25% ⊂ 50% ⊂ 100%): the same users at every size, so the comparison is fair |
| Weighted ALS (main contribution) | ✅ Tested, **did not help** | All three weightings were 4–9% below plain ALS (see 5.4). A negative result is also a finding. |
| Dataproc scaling | ✅ Partly | Laptop, one VM, 2/4/7 workers measured. After the credit ran out, a new Google Cloud account required a prepayment, so the heavy runs moved to free Kaggle notebooks (4 vCPU, 30 GB). |
| LSH for fast scoring | ❌ Not needed | We found two simpler, **exact** methods (popular candidates, bounded scoring). LSH did not finish on 10% in hours. |
| (not planned) Graph method RP3β | ✅ Best model | The data is a user–book graph, so we tried a graph method. Gonca built the 10% pilot; it was then scaled to the full data. |
| (not planned) ALS + popularity mix, series check, cold start | ✅ | To understand the weak spots and to test our conclusions |

**How to say it in the talk:** "We answered the proposal's question (the weights do not help). While measuring, we
found that the real bottleneck was scoring and solved it. Then a method that uses the graph structure of the data
tripled the accuracy."

---

## 4. Evaluation setup

![Time split](figures/fig_split.png)

**Time split.** Training before 1 September 2017, test after it (until 5 November). We split by time, not at random,
because in practice we predict the future from the past; a random split would leak future additions into training.

**Test targets.** For each user: books added after the cutoff that were not already on the user's shelf and that
appear in the training data. Books already on the shelf are never recommended (**shelf filter**).

**Users**
- Full data: **291,641 test users** (users with history and at least one test target).
- 10% sample: 28,725 users. The sample is picked by a hash of the user id (`xxhash64(user_id) mod 100 < p`), so the
  samples are nested: every 10% user is also in the 25% sample.
- **Cold start:** the 5,636 users with no history are evaluated separately (see 5.14).

**Validation period.** No setting was ever picked on the test set. For validation, training uses rows before
1 July and the targets are July–August (30,029 users at 10%). The best setting is frozen and run **once** on the
test set.

**Metrics** (`src/evaluation.py`). User u has test books T_u and a ranked list of 10 recommendations.
- **Recall@10** = hits in the top 10 / |T_u|: "what share of the added books did we find?"
- **AP@10** = Σ over hit positions r of precision@r, divided by min(|T_u|, 10); **MAP@10** is its mean: "how high
  did we place the hits?" It also rewards the order.
- Averaged over all evaluated users; a user with no hit counts as 0.

**Why are the numbers small (0.01–0.03)?** We pick 10 books from a 2.34-million-book catalog. Users add ~15 books in
two months on average (436 thousand targets for 28,725 users at 10%), so 10 recommendations can find at most 10 of
them. What matters is the relative difference: the graph finds 3.3× as many books as popularity.

**Significance tests** (`src/11_analysis.py`, `src/analysis_statistics.py`). Both methods run on the same users, so
the tests are **paired**: per user, the difference in Recall and AP of the two methods.
- 95% bootstrap interval: users resampled 1,000 times, mean difference each time.
- Paired t-test for the p-value.
- With 291 thousand users even small differences can be significant, so we always give the percentage difference
  together with p.

---

## 5. What we did, step by step

### 5.1 Parquet conversion and read speed (E1, E2)

**Problem:** gzip cannot be split, so Spark reads it with one task on one core. Repeating that in every experiment
would cost hours.

**Solution** (`src/01_convert_to_parquet.py`): read the file once and write Parquet.
- The schema is given explicitly (otherwise Spark reads the file twice to infer it).
- Review texts are dropped; only "has a review" (`is_reviewed`) is kept.
- Date strings become timestamps, text ids become integers (ALS needs integer ids).
- The data is partitioned by the year of `date_added`, so time filters read only the years they need.

| | gzip JSON | Parquet |
|---|---|---|
| Size | 11.49 GB | **5.68 GB** (no rows lost) |
| Input partitions | 1 | 85 |
| Two-column group-by | 260 s | **1.72 s** (mean of 5) |
| Conversion time | 16.3 min (once, laptop) | |

**Why so much faster?** Parquet is columnar (reads only the two needed columns), compressed and splittable (85 tasks
read in parallel). JSON must parse every line as text. Note: ~150× holds for this query only; a Parquet row count
comes from metadata, it is not a real scan.

### 5.2 Exploratory analysis (E3)

The findings in section 2. Spark SQL computed monthly volume, read and rating rates, the long tail and seasonality
(`src/03_eda.py`, `src/eda_figures.py`).

### 5.3 Time split and popularity (E4)

`src/04_split_and_popularity.py`, `src/evaluation.py`.
- **Popularity baseline:** the books added most in the 62 days before the cutoff, minus the books on the user's shelf.
- This simple method turned out strong; it became the bar every method had to clear.

### 5.4 Implicit ALS and weighted ALS: the proposal's main idea (E5)

**Implicit ALS** (Hu, Koren, Volinsky 2008; Spark MLlib). A 32-dimensional vector x_u per user and y_i per book; the
predicted score is the dot product x_uᵀy_i.
- Preference p_ui = 1 (shelved) or 0; confidence c_ui = 1 + α · r_ui.
- Objective: Σ c_ui (p_ui − x_uᵀy_i)² + λ(‖x_u‖² + ‖y_i‖²). Every book not shelved counts as a "weak 0".
- "Alternating": with the book vectors fixed, each user's least-squares problem has a closed form, then the other way
  round. That is why it parallelises in Spark: users and books are split into blocks.
- Settings: rank 32, α = 10, λ = 0.1, 10 iterations, seed 42, checkpoint every 5 iterations.

**Weighted ALS (our proposal):** confidence = 1 + w_read · read + w_rating · (rating ≥ 4) + w_review · reviewed.
To avoid leakage a signal counts only if `date_updated` is before the cutoff.

Result (validation period, 10%, Colab):

| Weights (read, rating, review) | Recall@10 | MAP@10 | Change in MAP |
|---|---|---|---|
| **0, 0, 0 (plain ALS)** | **0.01006** | **0.00748** | – |
| 1, 1, 1 | 0.00955 | 0.00704 | −5.9% |
| 1, 3, 3 | 0.00937 | 0.00684 | −8.6% |
| 0, 2, 4 | 0.00975 | 0.00716 | −4.3% |

**Interpretation:** we predict the next *shelf addition*, and most of those are new "to-read" books. Reading,
rating and reviewing are a different behaviour; weighting them may move the model away from what it is evaluated on
(this explanation was not tested). The one set with no weight on `is_read` hurt least. The first laptop test gave the
same result.

### 5.5 ALS tuning (E7)

Validation period, rank 16/32/64 × α 1/5/10/40 (Kaggle):

| Rank | α = 1 | α = 5 | α = 10 | α = 40 | Training |
|---|---|---|---|---|---|
| 16 | 0.0070 | 0.0071 | 0.0070 | 0.0067 | 326 s |
| 32 | 0.0077 | 0.0074 | 0.0075 | 0.0071 | 584 s |
| 64 | **0.0080** | 0.0080 | 0.0079 | 0.0075 | 1,191 s |

(MAP@10; popularity: 0.0081.) **Rank matters, α hardly does.** Even the best ALS only matches popularity on
validation. Rank 64 is not significantly different from popularity on the test set either (MAP p = 0.74), and it
trains twice as long, so the report keeps rank 32, α 10.

### 5.6 Scaling: laptop, one cloud machine, Dataproc (E6, E8)

ALS rank 32, seconds (± standard deviation of repeats):

| Setup | Sample | Training | Scoring (Spark's built-in method) |
|---|---|---|---|
| Laptop (Apple M4, 10 cores) | 10% | 63 ± 9 | 525 ± 135 |
| 1 cloud machine (4 vCPU) | 10% | 444 | 1,752 |
| Dataproc 2 / 4 / 7 workers | 10% | 243 / 159 / 105 | 1,170 / 471 / 308 |
| Laptop, 14 GB memory | 100% | **out of memory** | – |
| Laptop, 18 GB, 20 blocks | 100% | 612 | 8,781 (2.4 h) |
| Dataproc 7 workers (28 cores) | 100% | 466 ± 21 | 5,084 (1.4 h) |

- The cluster speeds up both steps, but the ALS block count changed with the cluster (8/16/28), so this is not a pure
  worker effect.
- A strong single machine (the laptop) is a good reference: it trains faster than the cluster up to 25%. This is
  McSherry's "COST" warning: compare with a good single machine first.
- **Spark settings (4 workers, one setting at a time):** 32 shuffle partitions are too few (~15% slower), 128 only
  speeds up training; disk-only storage makes scoring ~10% slower; with 8 blocks the busiest executor uses 4.5 GB of
  its 5 GiB heap, 32 blocks use the least memory; fewer, larger machines train faster but score slower.
- **The key observation:** in every setup most of the time goes to scoring (laptop, full data: 612 s training,
  8,781 s scoring). That led to 5.7.

### 5.7 The real bottleneck: scoring, and three fast methods (E9)

**Diagnosis.** Spark's `recommendForUserSubset` took 65–90% of the total time. Going from rank 16 to 64 made
scoring only 16% slower, so the time does not go into arithmetic but into the engine around it: a cross join of user
and book blocks, a shuffle and a sort per block.

**Method 1: broadcast scoring (exact)** (`src/topk.py`, `src/10_fast_scoring.py`)
- The book vectors (2.34M × 32 floats ≈ 300 MB) are sent to every worker **once** (broadcast).
- Each partition scores its users with a numpy matrix product and keeps the top 200 with `argpartition` (no full
  sort).
- No shuffle, no sort. The result is identical to Spark's (Gonca's audit: the same ordered lists for 100 users; the
  same Recall/MAP on 10%).

**Method 2: popular candidates.** The same, but only over the 20,000 books added most in the 62 days before the
cutoff (0.85% of the catalog): 117× less work. Why is no accuracy lost?

![Coverage](figures/fig_coverage.png)

- **98.5%** of ALS's own top 10 already lies in those 20,000 books: ALS recommends almost only current bestsellers,
  so Recall and MAP stay the same.
- But only 48% of the books users really added are in that list. Neither ALS nor popularity finds the long tail.
  That is a limit of ALS (one of the reasons for the graph method).

**Method 3: bounded scoring, fast and exact.** The question was "is scoring only 20k popular books acceptable?"
Recall/MAP are the same but 1.5% of the list entries differ. For an exact result:
1. Every user is scored against the popular 20k, skipping shelf books. s₁₀ = the user's 10th best score.
2. A rare book v can only enter the top 10 if u·v > s₁₀. Cauchy–Schwarz: u·v ≤ ‖u‖·‖v‖. So no rare book with
   ‖v‖ ≤ s₁₀ / ‖u‖ can enter the top 10.
3. The rare books are sorted once by length ‖v‖. For each user only the prefix with ‖v‖ > s₁₀/‖u‖ is scored.

The result is **provably exact** (tested against brute force on random data). On average 1,384 rare books are scored
per user: 0.06% of the 2.32 million. "Mostly popular books, rare ones only when they can matter" is exactly what
happens. The shelf filter also runs inside the worker, so the join with the 224-million-row training data disappears.

![Scoring time](figures/fig_scoring_time.png)

| Full data, 291,641 users | Cores | Total scoring | Recall@10 | MAP@10 | Overlap with exact top 10 |
|---|---|---|---|---|---|
| Laptop, Spark | 10 | 8,781 s | 0.0086 | 0.0058 | |
| Dataproc 7 workers, Spark | 28 | 5,084 s | 0.0085 | 0.0058 | |
| Kaggle, broadcast (mean of 4) | 4 | 3,827 s | 0.0085 | 0.0058 | 100% |
| Kaggle, popular 20k (mean of 4) | 4 | 448 s | 0.0085 | 0.0058 | 98.5% |
| **Kaggle, bounded (exact)** | 4 | **234 s** | 0.0085 | 0.0058 | **100%** |

- Bounded scoring is **22×** faster than the 28-core cluster, 18× faster than exact broadcast and 2.1× faster than
  popular-20k.
- More diverse: 9,120 different books across all top-10 lists (popular-20k: 6,652).
- "Total" includes the shelf filter and the evaluation (as in the earlier Spark measurements, so the comparison is
  fair).
- **Training is now the bottleneck:** ALS training takes 48 min on Kaggle on average, 8 min on 7 workers. Training
  scales well on a cluster.

### 5.8 LSH: tried, not needed

The plan was to transform the ALS vectors to a Euclidean space (Bachrach 2014) and find approximate nearest books
with Spark LSH. On the poetry subset, LSH kept ~11% of the books as candidates. On the full data that means ~250
thousand books per user, more than 12× the work of popular-20k. On the 10% sample it did not finish in hours on Colab
and was stopped. Bounded scoring is exact and faster, so LSH was not needed.

### 5.9 Scaling behaviour: data size, cores, session-to-session variation (E10)

![Data size](figures/fig_data_curve.png)

- **Popular-20k scoring grows linearly with the data:** 10% → 50% (5× the users) takes 4.1× the time. Work = users ×
  20,000.
- **Exact broadcast grows faster than the data:** 6.5×, because both users and books grow (1.39M books at 10%,
  2.34M at 100%). Work = users × all books.
- **Training grows slower than the data:** 2.4×.
- The accuracy is the same at every size.

![Cores](figures/fig_cores.png)

- 1 → 2 cores: 1.4–1.9× faster. 2 → 4 vCPU: no gain. Kaggle's 4 vCPUs are most likely 2 physical cores with
  hyper-threading (could not be checked).
- Memory grows with cores (every task holds its own copy): 6 GB on 1 core, 15.7 GB on 4.
- **Conclusion:** the speed-up comes from doing less work, not from more cores. The ranking of the methods is the
  same at every core count.
- **Session-to-session variation:** the same job ran 1.8–1.9× slower in some Kaggle sessions, while ratios within one
  session are stable (popular-20k vs broadcast: 8–9×). So we report the mean and range for absolute times and the
  same-session ratio for speed-ups. Recall/MAP were identical in every run (seed 42).

### 5.10 Is ALS better than popularity? (paired test)

| Full data, 291,641 users | ALS | Popularity | Difference | p |
|---|---|---|---|---|
| Recall@10 | 0.00851 | 0.00938 | −9.3% | 8e−10 |
| MAP@10 | 0.00577 | 0.00537 | +7.5% | 1e−5 |

Popularity finds more of the added books, ALS places its hits higher. On the 10% sample the MAP difference is not
significant (p = 0.42): **the full data is needed to tell the two apart,** which is one more reason to make full-data
runs cheap. 89% of users get the same score from both (usually 0).

### 5.11 ALS + popularity mix

Weighted reciprocal-rank fusion (RRF) of the two ranked lists:
score(book) = (1 − λ) / (60 + rank in ALS) + λ / (60 + rank in popularity).
λ was picked on validation (λ = 0.6) and used once on the test set.

| Full data | Recall@10 | MAP@10 |
|---|---|---|
| ALS | 0.00851 | 0.00577 |
| Popularity | 0.00938 | 0.00537 |
| **Mix (λ 0.6)** | **0.01131** | **0.00736** |

+21% / +37% over popularity, +33% / +28% over ALS, all p < 1e−60, for 94 s of extra work. The two methods are wrong
in different places: popularity brings "what is trending now", ALS "what fits the user's taste".

### 5.12 Graph method: RP3β (best model)

**Idea.** The data already is a graph: users and books are nodes, every shelf addition is an edge. "What else did
the people who read my books read?" can be asked as a three-step random walk on that graph:

**user → a book they read → the other readers of that book → the books those readers read**

(Christoffel et al. 2015, Paudel et al. 2016.) No model training, only sparse matrix products.

**Formula** (`src/graph.py`)
- The walk starts from the user's **last 50 books**. r = how recent the book is (0 = the latest).
  Book weight w_ui = (1/n_u)^α · 0.5^(r/15): recent books count more (half-life 15 books).
- Similarity from book i to book j:
  S[i, j] = Σ_v (1/readers(i))^α · (1/books(v))^α, then divided by deg(j)^β.
  The sum runs over the readers v who have both i and j among their recent books. readers(i): users with i among
  their recent books; books(v): the number of v's recent books; deg(j): the number of readers of j.
- **α** (0.35) softens the step probabilities, so readers with many books are not discounted too much.
- **β** (0.5) is the popularity penalty: the score of a book everyone reads is divided by deg(j)^β. Otherwise
  everything would end at Harry Potter.
- Each book keeps only its 400 strongest neighbours (sparsity). Target catalog: the 30,000 most popular books of the
  last 62 days.
- **Score:** score(u, j) = Σ_i w_ui · S[i, j]. Shelf books are removed and the top 10 kept. The very few users with
  fewer than 10 graph books (41 of 291,641) are filled up with popularity.

**How it runs at scale (the big-data side)**
- Graph: 870,453 users, 1,567,598 source books, 34.7 million edges (every user's last 50 books).
- Spark extracts each user's last 50 books from 224 million rows with a window function (`row_number` over user,
  ordered by date). These are two shuffles and half of the total time.
- Driver (scipy): S = (step 2) × (step 3) as a sparse matrix product, in blocks of 64 rows, keeping the top 400 per
  row. The result has 157.6 million non-zeros (1.27 GB).
- Workers: S is broadcast; each partition scores its users with a sparse product and applies the shelf filter
  locally. The same design as bounded ALS scoring.
- **Differences from Gonca's pilot:** the pilot collected all shelves on the driver, which does not fit for 291
  thousand users. Two new options: the walk may start from any recent book (`start=all`), and recency weighting
  (`decay`). With `start=popular, decay=0` the result is exactly the pilot's (checked on synthetic data).

**Tuning (one setting at a time, 10% validation period, MAP@10)**

![Graph tuning](figures/fig_graph_tuning.png)

- **Round 1:** pilot 0.0124 → 0.0173 (+40%). The largest gain: **using only the last 50 books** (0.0128 → 0.0156).
  What someone read in the last weeks predicts much better than their whole shelf. Then recency weighting (0.0171)
  and starting the walk from any book (0.0173).
- **Round 2:** the round-1 optimum was at the grid edge, so we searched around it: α 0.35, β 0.5, half-life 15,
  400 neighbours, 30k catalog: 0.0210 (+21%).
- Round 2 gained less on the full data (+2.6% recall, +6.2% MAP; +16% / +23% on the 10% test). Settings tuned on a
  sample transfer only partly; on the full data the graph is already denser. With per-step gains down to 1–4%, tuning
  stopped here.

**Results (full data, 291,641 users)**

![Accuracy](figures/fig_accuracy.png)

| Method | Recall@10 | MAP@10 | Distinct books (diversity) |
|---|---|---|---|
| Popularity | 0.00938 | 0.00537 | 71 |
| ALS | 0.00851 | 0.00577 | 9,040 |
| ALS + popularity | 0.01131 | 0.00736 | |
| Graph, round 1 | 0.02979 | 0.01977 | 19,220 |
| **Graph, round 2 (final)** | **0.03056** | **0.02100** | **26,914** |

- Round 1: recall +218% over popularity, +250% over ALS, +163% over the mix; MAP +268% / +243% / +169%. All six
  paired tests p ≈ 0 (t = 81–103).
- **Graph + ALS fusion does not help:** validation picked λ = 1, i.e. the graph alone. ALS adds nothing the graph
  does not know.
- **Diversity:** 26,914 different books, 3× ALS and 380× popularity.

**Speed (full data, one 4-vCPU Kaggle session)**

| Stage | Graph round 1 | Graph round 2 | ALS |
|---|---|---|---|
| Popular list | 9 s | 13 s | |
| Recent books + shelves (Spark) | 308 s | 487 s | |
| Model: graph build (scipy) / ALS training | 126 s | 216 s | 1,972–2,942 s |
| Scoring + shelf filter (workers) | 171 s | 367 s | 234 s (bounded) |
| **Total** | **623 s** | **1,094 s** | **≈ 2,200–3,200 s** |
| Peak RAM | 14.2 GB | 16.9 GB | |

![Speed and accuracy](figures/fig_speed_accuracy.png)

### 5.13 Is it just "the next book of the series"? (series check)

In the examples the graph mostly recommended the next volumes of series the user was reading. A likely question:
"does the model only find series continuations?" We measured it (`src/series_map.py`, `src/15_series.py`):

- **Series map:** the dataset's series ids do not connect the volumes (each id covers the editions of one work). We
  rebuilt series from (series title, first author): 82,922 series with 2–100 works, 665,846 books.
- **11%** of test books continue a series the user started; 39% of users have at least one.

| Full data | Recall@10 | MAP@10 | Series books among the hits |
|---|---|---|---|
| Popularity | 0.00938 | 0.00537 | 5.7% |
| Series rule (no model: unread next volumes) | 0.01965 | 0.01654 | 97% |
| Graph without series books | 0.02094 | 0.01321 | 0% |
| Graph (final) | 0.03056 | 0.02100 | 36.6% |
| **Graph + series rule (λ 0.3)** | **0.03132** | **0.02197** | |

- **Series are a big part of the signal:** a series rule with no model beats popularity, ALS and the mix.
- **But the graph is not only series:** with every series book removed it still beats popularity by +123% / +146%
  and keeps 78% of its hits. The graph also beats the series rule (+56% recall, +27% MAP).
- Graph + series rule gives a small but significant gain (+2.5% / +4.6%, p < 1e−14).

### 5.14 Cold-start users

Users with no history get popularity (`src/12_cold_start.py`):

| Sample | Users | Recall@10 | MAP@10 |
|---|---|---|---|
| 10% | 538 | 0.0255 | 0.0225 |
| 100% | 5,636 | 0.0215 | 0.0259 |

New users follow the trends: popularity's MAP is ~5× higher for them than for users with history.

---

## 6. An example: how the model decides for one user

The final graph setting was rebuilt on the full data (Kaggle `beyond-ratings-explain`, `src/16_explain.py`; the matrix
is identical to round 2: 157,561,745 non-zeros). Then 228 real test users were scored in a fixed order (users with
20–300 shelf books, first by `xxhash64(user_id)`). 40 of them have a book they really added in their top 10. For each
hit we computed how much each recent book contributed to its score and how many co-readers form that path. All 40
users: [results/explain_interactions_p100_named.md](../results/explain_interactions_p100_named.md).

**Main example: user 292802** (163 books on the shelf, added 1 book in the test period).

![Example user](figures/fig_example_user.png)

- Recent books: *Exit West, Home Fire, Elmet, Solar Bones, Autumn, Reservoir 13*… all six are on the **2017 Booker
  Prize longlist**.
- The graph's top 10: *Days Without End, Lincoln in the Bardo, The Ministry of Utmost Happiness, 4 3 2 1, Swing Time,
  The Underground Railroad*… six of them are on the same longlist. In the test period the user added **The Ministry of
  Utmost Happiness**: the graph's 3rd recommendation.
- The model was given no prize, genre or author information. It found "a reader of the Booker longlist" from
  co-reading alone. Popularity's list (*The Gentleman's Guide to Vice and Virtue, The Hate U Give, Final Girls, Harry
  Potter*…) has no hit for this user.
- Where the score comes from: *Exit West* 19%, *Home Fire* 15%, *Reservoir 13* 12%, *Elmet* 11%, *Solar Bones* 10%;
  the other 33% from the remaining 45 recent books. The latest book contributes most (recency weighting).

**A piece of the graph:** the strongest path.

![Graph piece](figures/fig_graph_piece.png)

- 5,820 readers have *Exit West* among their last 50 books and 4,056 have *The Ministry of Utmost Happiness*; **442
  have both.** The walk goes through those 442 readers: user → Exit West → these readers → The Ministry of Utmost
  Happiness.
- Each reader's contribution shrinks with (1/their number of books)^α, and the target's score is divided by its
  popularity deg(j)^β. That is why a book with 4,056 readers can rank above a bestseller with 50,000.

**Second example, a series: user 342490.** The latest book is *Red Rising* (#1). The graph's 1st recommendation is
*Golden Son* (#2) and its 5th is *Morning Star* (#3); the user added both in the test period. 82% of the score comes
from one book, *Red Rising*; 2,770 readers have both among their recent books. The rest of the list are first books of
similar fantasy series (*Mistborn, The Way of Kings, The Lies of Locke Lamora*).

**How to tell it in the talk:** "The model does not know this user reads the Booker nominees. Of the 5,820 people who
read Exit West, 442 also read The Ministry of Utmost Happiness. The graph draws that line, and the user really adds the
book." One slide shows both how the method works and why it beats ALS.

*Note to check:* the longlist is our reading, not the model's. The 2017 list: 4 3 2 1, Days Without End, History of
Wolves, Exit West, Solar Bones, Reservoir 13, Elmet, The Ministry of Utmost Happiness, Lincoln in the Bardo, Home Fire,
Autumn, Swing Time, The Underground Railroad. Check it once against the official list before the talk.

---

## 7. Final results and evaluation

**Accuracy (full data, 291,641 test users)**

| Method | Recall@10 | MAP@10 | vs popularity |
|---|---|---|---|
| Popularity | 0.00938 | 0.00537 | – |
| Implicit ALS (rank 32, α 10) | 0.00851 | 0.00577 | −9% / +7% |
| ALS + popularity | 0.01131 | 0.00736 | +21% / +37% |
| **Graph RP3β (final)** | **0.03056** | **0.02100** | **+226% / +291%** |
| Graph + series rule | 0.03132 | 0.02197 | +234% / +309% |

**Time (full data)**

| Job | Before | After | Gain |
|---|---|---|---|
| Read (group-by) | 260 s (gzip) | 1.72 s (Parquet) | ~150× |
| ALS recommendations for all users | 5,084 s (28-core cluster) | 234 s (4 vCPU, exact) | 22× |
| ALS end to end | ~93 min (7 workers) | ~53 min (one machine) | |
| Best model end to end | – | 1,094 s (graph, 4 vCPU) | ~3× faster than ALS |

**The evaluation in one sentence:** our best model is both the most accurate and the fastest. The big-data gains came
not from "more machines" but from **doing less, and the right, work**: a columnar format, broadcast + local compute
(no shuffle), pruning with a mathematical bound, and a sparse graph.

---

## 8. Challenges and how we solved them

| Challenge | What happened | Solution |
|---|---|---|
| gzip is not splittable | 11.5 GB read by one task | Convert once to Parquet, partitioned by year |
| Laptop crashed on the full data | ALS training ran out of memory at 14 GB | 18 GB + 20 blocks; later Kaggle (30 GB) |
| Scoring took 90% of the time | Spark's cross join + shuffle + sort | Broadcast + numpy + argpartition; popular candidates; Cauchy–Schwarz bound |
| Is "only 20k books" fair? | 1.5% of list entries differ | Bounded scoring: exact and faster |
| Google Cloud credit ran out | A new account required a prepayment | Free Kaggle CPU notebooks (no Internet: PySpark wheel from a separate dataset) |
| Kaggle speed varies between sessions | The same job 1.9× slower | Same-session ratios; 3–4 repeats; CPU model recorded; heavy runs alone |
| Colab is slow (2 cores) | Each weight run ~2 h, 86% of it Spark's scoring | Only validation runs there; heavy jobs on Kaggle |
| LSH too slow | Did not finish on 10% in hours | Simpler, exact methods |
| The pilot graph would not fit the driver | 291k users' shelves on the driver | Scoring and shelf filter in the workers, S broadcast |
| Series ids do not link volumes | Harry Potter 1 and 2 have different series ids | A new series map by (series title, first author) |
| Kaggle unpacked a `.gz` file | Series file not found, the job stopped | The script accepts both `.csv.gz` and `.csv` |
| Risk of test leakage | In tuning and in the signals | Validation period; signals only if `date_updated` is before the cutoff |

---

## 9. Our findings (the main messages of the talk)

1. **In big data the bottleneck may not be where you expect it: measure.** We focused on distributing training; the
   time was in producing recommendations.
2. **The right algorithm beats hardware.** One 4-vCPU machine is 22× faster than a 28-core cluster, with an exact
   result. Going from 2 to 4 cores gained nothing; doing 100× less work did.
3. **Behaviour signals (read, rating, review) do not help predict shelf additions.** The target behaviour
   (discovering, "to-read") and the signals (reading, judging) are different.
4. **ALS barely beats popularity.** 98.5% of its recommendations are current bestsellers; it does not reach the long
   tail.
5. **Using the graph structure tripled the accuracy,** with no training and in less time. The biggest factor: the
   user's **recent** books.
6. **Part of the gain is series continuation, but not all of it.** Without series books the graph still has more than
   2× the recall of popularity.
7. **Tuning on a sample transfers only partly** (+23% on the 10% test, +6% on the full data). Running on the full data
   matters: some differences were significant only on the full data.

---

## 10. Limitations (to say honestly)

- **The new methods were not measured on a real cluster** (Google Cloud required a prepayment). The cluster numbers
  are Spark's scoring from before the credit ran out; the speed-ups were measured on one machine.
- **The graph is built on the driver.** Fine for a 1.27 GB matrix; much larger data would need a distributed sparse
  product (block-wise in Spark).
- **Kaggle's CPU varies,** and its 4 vCPUs are probably 2 physical cores. Absolute times can vary up to ~90%; the
  ratios are robust.
- **Tuning was done on the 10% sample.** Tuning on the full data is more expensive and gained less.
- **Only three weight sets were tried.** Another combination might help, but the trend was consistent (all worse).
- **The metrics are small numbers** (0.01–0.03). That is the nature of this task (a 2.3-million-book catalog); the
  relative differences and the significance tests are the evidence.

---

## 11. Likely questions and answers

**Data and evaluation**
- *Why a time split and not a random one?* The real use is predicting the future from the past. A random split leaks
  future additions into training and makes the result optimistic.
- *Why 1 September?* The data ends on 5 November 2017: two months of test, 4.99 million additions, no unusual month
  like the January peak.
- *MAP@10 vs Recall@10?* Recall counts how many we found; MAP also measures at which position we placed them.
- *Why are the numbers so small?* We pick 10 out of 2.34 million books; random guessing is ~10/2.3M. Even popularity
  is a strong bar. What matters is the relative difference and its significance.
- *What happens to cold-start users?* Popularity, reported separately; it works even better for them.
- *Did you tune on the test data?* No. Every setting was picked on the July–August validation period; the test set
  was run once.
- *Are the differences significant?* Paired bootstrap (1,000 resamples) and t-test over 291,641 users; for the graph
  t = 81–103.

**ALS and fast scoring**
- *What is implicit ALS?* Matrix factorisation that learns 32-dimensional vectors for users and books and treats every
  book not shelved as a low-confidence "no". Solved by alternating least squares in closed form, parallel over blocks
  in Spark.
- *Why is broadcast fast?* Spark's method cross-joins user and book blocks, shuffles and sorts. We send the book matrix
  to each worker once and do a local numpy matrix product: no network traffic, no sort.
- *Why is bounded scoring exact?* Cauchy–Schwarz: u·v ≤ ‖u‖‖v‖. A book's score cannot exceed this upper bound; if the
  bound is below the 10th score, the book cannot enter the top 10, so it is not scored.
- *Why 20,000 books?* 98.5% of ALS's top 10 is there; 50k gives 99.6% but saves less time. The bounded method checks
  the rest exactly anyway.
- *Why not LSH?* We tried it: it kept many candidates per user and is approximate. Bounded scoring is exact and faster.
- *Why rank 32?* Rank 64 is slightly better but not significantly different from popularity, and trains twice as
  long.

**Graph method**
- *RP3β in one sentence?* "Books read by the people who read your recent books, but not books everyone reads."
- *What do α and β do?* α softens the step probabilities, (1/degree)^α. β penalises popular books: the score is
  divided by deg(j)^β.
- *Why no training?* The similarity comes directly from counts (co-reading). No gradients, no iterations, one sparse
  matrix product.
- *Why better than ALS?* ALS summarises each user in 32 numbers; that is an average taste and drifts towards
  bestsellers. The graph looks directly at the user's recent books and uses concrete co-reading links (the next volume
  of a series, another book by the same author, a new release in the same genre).
- *Is the graph single-machine?* The matrix is built on the driver (1.27 GB). Extracting recent books (224M rows) and
  scoring run distributed in Spark. For larger data the matrix product can be split into blocks in Spark.
- *Does it only find series continuations?* No: without series books it still has 2.2× the recall of popularity and
  keeps 78% of its hits.
- *Did you combine the graph and ALS?* Yes; validation picked "graph only": ALS adds nothing.

**Big data and scaling**
- *Didn't you use a cluster?* We did: 2/4/7 Dataproc workers were measured (E6, E8). After the credit ended we measured
  the new methods on one machine and showed how one machine beats the cluster. For steps that scale, like training, a
  cluster still helps (8 min vs 48 min).
- *Why are 4 cores not faster than 2?* Most likely 4 vCPU = 2 physical cores + hyper-threading. The arithmetic-heavy
  part gains a little, the rest does not.
- *Are the timings reliable?* Within one session the repeats vary by 1–8%; between sessions by up to 1.9×. So we give
  same-session ratios and the range of 3–4 repeats.
- *Why is Parquet so fast?* Columnar (only the needed columns), compressed, splittable (parallel reads) and typed (no
  JSON parsing).

---

## 12. Suggested flow for the 12-minute talk

| Minutes | Slide | Main message | Figure |
|---|---|---|---|
| 0–1 | Problem | 228M additions, predict the next book; why it is hard | Pipeline |
| 1–2.5 | Data | Long tail, 54% unrated, read rate falling | EDA figures |
| 2.5–3.5 | Evaluation | Time split, validation, Recall/MAP, paired tests | `fig_split` |
| 3.5–4.5 | Proposal and weighted ALS | Proposed, measured, did not help | Weights table |
| 4.5–7 | The scoring bottleneck | 90% scoring → broadcast → popular candidates → bounded (Cauchy–Schwarz) | `fig_coverage`, `fig_scoring_time` |
| 7–8 | Scaling | Data size, cores, cluster comparison | `fig_data_curve`, `fig_cores` |
| 8–10.5 | Graph RP3β | Idea, example user, tuning, result | Example figures, `fig_graph_tuning`, `fig_accuracy` |
| 10.5–11.5 | Series check + final comparison | Not only series; fast and accurate | `fig_speed_accuracy` |
| 11.5–12 | Findings | Three sentences | |

It helps if each of us presents one part; in the Q&A, the owner of that part answers.

---

## 13. Glossary

| Term | Meaning |
|---|---|
| Implicit feedback | Behaviour (shelving) instead of explicit ratings; not shelving is not disliking |
| ALS | Alternating Least Squares: matrix factorisation that solves user and book vectors in turn |
| Rank | The size of the ALS vectors (32) |
| Broadcast | Sending a variable to every Spark worker once |
| Shuffle | Redistributing data between workers by key (expensive: network + disk) |
| Partition | A piece of the data processed in parallel |
| Top-K / argpartition | Finding the K largest values without a full sort (O(n)) |
| Cauchy–Schwarz | u·v ≤ ‖u‖‖v‖ |
| RP3β | A three-step random walk recommender with a popularity penalty |
| RRF | Reciprocal Rank Fusion: combining two rankings with 1/(60 + rank) |
| Paired bootstrap | A confidence interval from resampling per-user differences on the same users |
| Cold start | A user with no history |
| Long tail | A few popular items and very many rare ones |

---

## 14. Who did what

| | Proposal + interim | Final phase |
|---|---|---|
| **Büşra** | Spark and Google Cloud setup, data download, Parquet conversion, cluster scaling (E1, E6) | Kaggle setup, fast scoring (broadcast, popular, bounded), data-size curve, core test, significance, mix, scaling and tuning the graph on the full data, series check, examples |
| **Sude** | Time split, evaluation code, ALS models and tuning (E4, E5, E7) | *(Sude adds her final-phase work here)* |
| **Gonca** | EDA and figures, read benchmark, Spark settings comparison (E2, E3, E8) | Graph method RP3β pilot (10%, validation + test), Spark/broadcast correctness audit, unit tests |

---

## 15. File map

| What | Where |
|---|---|
| All result tables | `results/RESULTS_KAGGLE.md` |
| Raw measurements | `results/metrics.jsonl` (laptop, Dataproc), `metrics_kaggle.jsonl`, `metrics_colab.jsonl` |
| Parquet + split | `src/01_convert_to_parquet.py`, `src/04_split_and_popularity.py`, `src/evaluation.py` |
| ALS + tuning | `src/05_als.py`, `src/06_tune_als.py` |
| Fast scoring | `src/topk.py`, `src/10_fast_scoring.py` |
| Significance, coverage, mix | `src/11_analysis.py`, `src/analysis_statistics.py` |
| Graph | `src/graph.py`, `src/14_graph.py` (Gonca's pilot: `src/13_graph_rp3b.py`, `src/rp3b_core.py`) |
| Series check | `src/series_map.py`, `src/15_series.py` |
| Explained example | `src/16_explain.py`, `report/explain_figures.py` |
| Kaggle runs | `kaggle/run_kaggle.py`, `kaggle/push.sh` |
| Figures of this guide | `report/presentation_figures.py` → `docs/figures/` |
