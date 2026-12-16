# Beyond Ratings: Presentation Preparation Guide

*YZV411E Big Data Analytics · Sude Dilay Tunç, Büşra Şahin, Gonca Kaplan · December 2026*

This guide is for the three of us, so that each of us knows every detail of the project in the same way before the
presentation. It covers the problem, the data, the methods we used, what we did step by step, the results, the
challenges and answers to likely questions. Turkish version: SUNUM_REHBERI.

- **Main message:** how we handled the big-data problem of a 228-million-row dataset: first we measured where the
  time went, then we removed that work with better methods.
- Every number comes from the measurement files (`results/metrics*.jsonl`). Readable tables:
  `results/RESULTS_KAGGLE.md`.
- The figures are in English so they can go straight into the slides (`docs/figures/`).
- Presentation: 12 minutes of talk + 5 minutes of questions; 70% of the project grade. Graded on content, delivery,
  timing, Q&A, technical depth and quantitative results.

---

## 0. Summary: the big-data problem and how we solved it

We predict **the next book a Goodreads user will add to a shelf**: 228.6 million shelf additions, 876 thousand users,
2.36 million books. At this scale we hit three bottlenecks, and we measured and solved each one:

![The big-data problem](figures/fig_bigdata.png)

1. **Reading:** the 11.5 GB compressed JSON cannot be split, so one task reads it. We converted it once to columnar
   Parquet: the same query went from 260 seconds to 1.7 seconds.
2. **Scoring:** recommending 10 books to every user means 6.8 × 10¹¹ scores. Spark's built-in function took ~90% of the
   total time. With our own methods (broadcast + a mathematical bound) the recommendations for all users went from
   5,084 seconds on a 28-core cluster to **234 seconds** on one 4-core machine, with exactly the same result.
3. **Model:** ALS barely beat popularity. A random walk that uses the graph structure of the data (RP3β) gave 3.6× the
   accuracy of ALS and is 3× faster (no model training).

| Full data, 291,641 test users | Popularity | ALS | **Graph (RP3β)** |
|---|---|---|---|
| Recall@10 | 0.0094 | 0.0085 | **0.0306** |
| MAP@10 | 0.0054 | 0.0058 | **0.0210** |
| End-to-end time, one 4-vCPU machine | – | ~3,176 s | **1,094 s** |

The proposal's main idea (ALS weighted by reading, rating and review signals) was tested and **did not help**. That is
a finding too: the behaviour we predict (discovering a new book) is different from those signals.

---

## 1. Problem

**Task:** from a user's shelf history up to 1 September 2017, predict the books they will add in the next two months.
Each user gets 10 recommendations, and we measure how many of them the user really added.

**Why it is hard**
- **The catalog is huge:** we pick 10 out of 2.34 million books.
- **The data is very skewed (long tail):** the most popular 1% of books get 53% of all additions. So "recommend the
  bestsellers to everyone" (popularity) is a very strong rival.
- **Hardly any explicit ratings:** 54% of additions have no rating. We only know "added to a shelf" (implicit feedback).
  Not adding a book does not mean disliking it.

**Why it is a big-data problem**
- The main file is 11.5 GB of gzip JSON. gzip cannot be split, so Spark reads it with **one task**, on one core.
- Training, joins and window operations on 228 million rows hit memory and time limits on one machine.
- The heaviest part is **scoring:** 291,641 test users × 2.34 million books = **6.8 × 10¹¹ scores**, each a
  32-dimensional dot product.

---

## 2. Dataset

**Source:** the UCSD Goodreads dataset (Wan & McAuley, RecSys 2018; Wan et al., ACL 2019), collected from public
shelves in 2017.

| File | Size | Used for |
|---|---|---|
| `goodreads_interactions_dedup.json.gz` | 11.5 GB (gzip) | Main data; the only interaction file with dates |
| `book_id_map.csv`, `user_id_map.csv` | 38 + 35 MB | Text ids → the integer ids Spark ALS needs |
| `goodreads_books.json.gz` | 2.1 GB (gzip) | Title, author, series: only for examples and the series map, not a model input |

**Key numbers**

| Measure | Value |
|---|---|
| Interactions (shelf additions) | 228,648,342 |
| Users / books | 876,145 / 2,360,650 |
| Read / rated / reviewed | 49.0% / 45.7% / 7.1% |
| Additions in the test period (1 Sep – 5 Nov 2017) | 4,990,737 |
| Median additions per user / per book | 100 / 9 |

### The Parquet layout we built

The raw JSON was read once and written to Parquet with the schema below (`src/01_convert_to_parquet.py`). The data is
split into folders by the year of `date_added`: `interactions/year=2007/ … year=2017/part-*.snappy.parquet` (snappy
compression, 5.68 GB in total, 1,306 files). `year` lives in the folder name, not inside the files.

| Column | Type | Meaning | How we used it |
|---|---|---|---|
| `user_id` | int32 | User (converted from the text id) | ALS and graph |
| `book_id` | int32 | Book (converted from the text id) | ALS and graph |
| `date_added` | timestamp | When the book was shelved | Time split, recent books, popularity |
| `is_read` | bool | Read or not | Weighted ALS |
| `rating` | int32 | 0–5 stars, 0 = no rating | Weighted ALS (rating ≥ 4) |
| `is_reviewed` | bool | Has a review (the review text was dropped) | Weighted ALS |
| `date_updated` | timestamp | Last update | Leakage control |
| `read_at` | timestamp | Date read | – |

Real rows from the Parquet files (the title is not in Parquet; it is added here for readability):

| user_id | book_id | (book) | date_added | is_read | rating | is_reviewed | date_updated |
|---|---|---|---|---|---|---|---|
| 846739 | 821 | *1984* | 2017-01-26 04:46 | true | 0 | false | 2017-01-26 04:47 |
| 147560 | 1312 | *Big Little Lies* | 2017-03-28 19:55 | true | 4 | false | 2017-04-17 14:43 |
| 367180 | 1402 | *The Book Thief* | 2017-06-02 08:13 | false | 0 | false | 2017-06-02 08:13 |
| 297951 | 944 | *Harry Potter and the Half-Blood Prince* | 2017-02-26 23:08 | false | 0 | false | 2017-02-26 23:08 |
| 208942 | 1402 | *The Book Thief* | 2017-09-20 14:24 | true | 2 | false | 2017-09-20 14:24 |

The last row falls in the test period (after 1 September): it is a **prediction target**. The others are training data.

### Exploratory findings for the talk

![Additions per month](figures/fig_eda_months.png)

- Since 2012 there are ~3 million additions a month, with a peak every January (new-year reading goals). Our test
  period (Sep–Oct) contains no January, so these are "normal" months.
- **The read share is falling:** in 2009, 74% of additions were already read; in 2017, 31%. Most recent additions are
  on the "to-read" shelf. This already suggested that reading signals would be weak for predicting new additions.

![Long tail](figures/fig_long_tail.png)

- **Long tail:** the most popular 1% of books get 53% of all additions. This makes popularity strong, and it makes some
  Spark blocks very large (data skew).

---

## 3. The methods and techniques we used

This section explains, in order, every technique a question might be about. The results are in section 6.

### 3.1 Spark basics: why they matter

Spark splits the data into **partitions** and processes them in parallel on **workers**. The **driver** plans the job
and collects small results. Four ideas matter for us:

| Concept | What | Why it matters |
|---|---|---|
| Partition | A piece of the data processed in parallel | The number of pieces sets the parallelism. A gzip file is one piece: one core. |
| Shuffle | Redistributing data between workers by key (join, groupBy, sort) | The most expensive operation: network + disk. Avoid it when possible. |
| Broadcast | Sending a small dataset to every worker **once** | Removes the shuffle when a big table meets a small one. |
| Cache | Keeping reused data in memory | Avoids reading the same data from disk again and again. |

Most of the speed-ups in this project come from these four ideas: **removing shuffles** and **not doing unnecessary
work.**

### 3.2 Parquet: columnar and partitioned data

- **Columnar:** a query reads only the columns it needs (a two-column group-by does not read all 8 columns).
- **Splittable and compressed:** 85 tasks read in parallel; with snappy, 11.5 GB → 5.7 GB.
- **Typed:** dates and numbers are stored as such; no parsing every line from text as with JSON.
- **Partitioned by year:** a filter like "rows before 1 September" never opens the folders of years it does not need
  (partition pruning).

### 3.3 Implicit ALS (matrix factorisation)

![ALS](figures/fig_als.png)

- The user × book matrix has 2 trillion cells, but only 0.011% are filled. ALS approximates it as the product of two
  small matrices: a 32-number vector for every user and a 32-number vector for every book.
- **Prediction:** score(user, book) = the dot product of the two vectors. The 10 highest-scoring books not on the shelf
  are the recommendations.
- **Implicit:** a filled cell means "shelved", with confidence 1 + α (α = 10). An empty cell counts as a weak "no".
  Objective: Σ c_ui (p_ui − x_uᵀy_i)² + λ(‖x_u‖² + ‖y_i‖²) (Hu, Koren, Volinsky 2008).
- **Alternating least squares:** with the book vectors fixed, each user's vector has a closed-form solution (one small
  linear system), then the other way round. Users are solved independently, so Spark splits them into blocks and solves
  them in parallel.
- Our settings: rank 32, α = 10, λ = 0.1, 10 iterations, seed 42.
- **Weighted ALS (the idea in our proposal):** confidence = 1 + w₁·read + w₂·(rating ≥ 4) + w₃·reviewed. To avoid
  leakage, a signal counts only if `date_updated` is before the cutoff.

### 3.4 Top-10 scoring: Spark's method and our broadcast method

![Broadcast](figures/fig_broadcast.png)

**Spark's built-in method** (`recommendForUserSubset`) **cross-joins** user blocks with book blocks, **shuffles** all
the scores and **sorts** each block. Going from rank 16 to 64 (4× the arithmetic) made it only 16% slower: the time
goes into the shuffle and the sorting, not into the arithmetic.

**Our broadcast scoring** (`src/topk.py`):
1. The book vectors (2.34 million × 32 numbers ≈ 300 MB) are sent to every worker **once**.
2. Each worker scores its users with one numpy matrix product.
3. It finds the top 10 with `argpartition`: no full sort, linear time.
4. Shelf books are removed inside the worker.

No shuffle, no sort, and exactly the same result as Spark (Gonca's audit: identical ordered lists for 100 users).

### 3.5 Popular candidates

The same broadcast method, but only over the **20,000 books** added most in the 62 days before the cutoff (0.85% of
the catalog): 117× less work. 98.5% of ALS's own top 10 is already in those books, so Recall and MAP do not change. But
1.5% of the list entries can differ: it is not exact.

### 3.6 Bounded scoring: fast and exact

![Bounded scoring](figures/fig_bounded.png)

The question was: "Is scoring only the 20k popular books acceptable? Couldn't we miss a rare book that fits the user
very well?" The answer: look at rare books **only when they can matter**.

1. The user is first scored against the 20,000 popular books. s₁₀ = the user's 10th best score.
2. **Cauchy–Schwarz inequality:** the dot product of two vectors cannot exceed the product of their lengths:
   u·v ≤ ‖u‖·‖v‖. So a book with length ‖v‖ ≤ s₁₀ / ‖u‖ can never beat s₁₀ and cannot enter the top 10.
3. The rare books are sorted by length once. For each user only the prefix above the bound is scored.

The result is the **provably exact** top 10 (tested against brute force). On average only 1,384 rare books are scored
per user: 0.06% of the 2.32 million.

### 3.7 LSH (tried, not used)

Locality-Sensitive Hashing finds approximate nearest books by putting similar vectors into the same bucket (the ALS
vectors are first transformed to a Euclidean space, Bachrach 2014). The proposal planned to speed up scoring with it.
It kept ~11% of the books as candidates per user (~250 thousand books on the full data) and gave approximate results.
Bounded scoring is exact and much faster, so LSH was not needed.

### 3.8 Graph method: the RP3β random walk

The data already is a graph: users and books are nodes, every shelf addition is an edge. "What else did the people who
read my recent books read?" is a three-step walk on that graph:

**reader → a book they read recently → that book's other readers → the books those readers read**

(Christoffel et al. 2015; Paudel et al. 2016.) Section 7 walks through it with a real reader.

- **Start:** the reader's last 50 books. Recent books weigh more: weight = (1/n)^α · 0.5^(r/15), where r = how many
  books ago it was added (half-life 15 books).
- **Book-to-book similarity:** S[i, j] = Σ_v (1/readers(i))^α · (1/books(v))^α, then divided by j's number of readers to
  the power β. The sum runs over the readers v who have both i and j among their recent books.
    - readers(i): users with i among their recent books; books(v): the number of v's recent books.
    - **α = 0.35:** softens the step probabilities, so readers with many books are not discounted too much.
    - **β = 0.5:** popularity penalty. Books everyone reads are penalised; otherwise every list would be Harry Potter.
- **Score:** score(reader, j) = Σ_i weight(i) · S[i, j]. Shelf books are removed and the top 10 kept.
- Each book keeps its 400 strongest neighbours (sparsity); the target catalog is the 30,000 most popular books of the
  last 62 days.
- **No training:** the similarity comes directly from co-reading counts; one sparse matrix product.

**How it runs at scale**

| Step | Where | Size | Time |
|---|---|---|---|
| Each reader's last 50 books (window, `row_number`) | Spark, 224M rows | 870K readers, 34.7M edges | 487 s |
| S = (step 2) × (step 3), top 400 per row | Driver, scipy sparse product in blocks of 64 rows | 1.57M × 30K, 157.6M values (1.27 GB) | 216 s |
| Scoring + shelf filter | Workers, S broadcast | 291,641 readers | 367 s |

Gonca's 10% pilot collected every shelf on the driver, which does not fit in memory for 291 thousand users. In the
full-data version, scoring and filtering moved into the workers (the same design as bounded ALS scoring), and two
options were added: starting the walk from any recent book and recency weighting. With the pilot's settings the result
is identical to the pilot.

### 3.9 Combining two lists: RRF

Weighted Reciprocal Rank Fusion: score(book) = (1 − λ)/(60 + rank in A) + λ/(60 + rank in B). λ is picked on the
validation period. We used it for ALS + popularity and for graph + series rule.

### 3.10 Series rule (a check)

A simple rule with no model: for each series in the reader's last 50 books, the volumes not read yet (most recent
series first), filled up with popularity. It was written to measure how much of the graph's success is "the next book
of the series". The dataset's series ids do not link the volumes, so we rebuilt series from (series title, first
author).

### 3.11 Evaluation and statistics

- **Recall@10** = hits in the top 10 / number of books the user added: "what share of their additions did we find?"
- **MAP@10** also rewards the order. AP@10 = Σ over hit positions r of precision@r, divided by min(books added, 10);
  MAP is its mean over users.
- **Paired tests:** both methods run on the same users, so we take the per-user difference: a 95% bootstrap interval
  (users resampled 1,000 times) and a paired t-test.

---

## 4. What we proposed and what we did

| The proposal's plan | Status | What changed and why |
|---|---|---|
| gzip → Parquet, read benchmark | ✅ | ~150× faster query |
| Time split, Recall/MAP, popularity and ALS baselines | ✅ | Added a validation period and paired significance tests |
| Genre subset for prototyping | 🔄 | Nested user samples instead (10% ⊂ 25% ⊂ 50% ⊂ 100%): the same users at every size |
| **Weighted ALS (main contribution)** | ✅ tested, **did not help** | All three weightings were 4–9% below plain ALS |
| Dataproc scaling | ✅ partly | 1 VM and 2/4/7 workers measured. After the credit ran out, a new account required a prepayment; the heavy runs moved to free Kaggle notebooks (4 vCPU, 30 GB) |
| LSH for fast scoring | ❌ not needed | Simpler, exact methods (3.4–3.6) |
| (not planned) Graph method RP3β | ✅ best model | The data is a graph, so we tried it; Gonca's 10% pilot, then scaled to the full data |
| (not planned) Mix, series check, cold start | ✅ | To understand weak spots and test our conclusions |

**In the talk:** "We answered the proposal's question (the weights do not help). While measuring, we found that the
real bottleneck was scoring and solved it. Then we tripled the accuracy by using the graph structure of the data."

---

## 5. Evaluation setup

![Time split](figures/fig_split.png)

- **Split by time:** training before 1 September 2017, test after it. A random split would leak the future into
  training.
- **Test targets:** books added after the cutoff, not already on the user's shelf, and seen in training. Shelf books
  are never recommended (shelf filter).
- **Users:** 291,641 test users on the full data; 28,725 on the 10% sample. Samples are picked by a hash of the user
  id, so they are nested. The 5,636 users without history (cold start) were evaluated separately.
- **Validation:** no setting was ever picked on the test set. We trained on data before 1 July and predicted
  July–August; the best setting was frozen and run once on the test set.
- **Why are the numbers small (0.01–0.03)?** We pick 10 out of 2.34 million books, and users add ~15 books in two
  months on average, so 10 recommendations can find at most 10 of them. What matters is the relative difference: the
  graph finds 3.3× as many books as popularity.

---

## 6. What we did, step by step, and the results

### 6.1 Parquet conversion and read speed

| | gzip JSON | Parquet |
|---|---|---|
| Size | 11.49 GB | **5.68 GB** (no rows lost) |
| Tasks reading in parallel | 1 | 85 |
| Two-column group-by | 260 s | **1.72 s** (mean of 5) |
| Conversion | 16.3 min, once | |

Note: ~150× holds for this query, it is not a general factor.

### 6.2 Time split and popularity

Popularity (the most-added books of the last 62 days) turned out strong and became the bar every method had to clear.

### 6.3 Weighted ALS: the proposal's idea

Validation period, 10% sample:

| Weights (read, rating, review) | Recall@10 | MAP@10 | Change in MAP |
|---|---|---|---|
| **0, 0, 0 (plain ALS)** | **0.01006** | **0.00748** | – |
| 1, 1, 1 | 0.00955 | 0.00704 | −5.9% |
| 1, 3, 3 | 0.00937 | 0.00684 | −8.6% |
| 0, 2, 4 | 0.00975 | 0.00716 | −4.3% |

We predict the next shelf addition; most of those are new "to-read" books. Reading, rating and reviewing are a
different behaviour; weighting them may move the model away from its target (this explanation was not tested).

### 6.4 ALS tuning

Validation period, rank 16/32/64 × α 1/5/10/40 (MAP@10):

| Rank | α = 1 | α = 5 | α = 10 | α = 40 | Training |
|---|---|---|---|---|---|
| 16 | 0.0070 | 0.0071 | 0.0070 | 0.0067 | 326 s |
| 32 | 0.0077 | 0.0074 | 0.0075 | 0.0071 | 584 s |
| 64 | **0.0080** | 0.0080 | 0.0079 | 0.0075 | 1,191 s |

Popularity: 0.0081. **Rank matters, α hardly does.** Even the best ALS only matches popularity; rank 64 is not
significantly different from popularity on the test set either (p = 0.74) and trains twice as long. We kept rank 32,
α 10.

### 6.5 Cluster scaling (Google Cloud Dataproc)

ALS rank 32 with Spark's own scoring, seconds:

| Setup | Sample | Training | Scoring |
|---|---|---|---|
| Laptop (10 cores) | 10% | 63 | 525 |
| 1 cloud machine (4 vCPU) | 10% | 444 | 1,752 |
| Dataproc 2 / 4 / 7 workers | 10% | 243 / 159 / 105 | 1,170 / 471 / 308 |
| Laptop (18 GB, 20 blocks) | 100% | 612 | 8,781 |
| Dataproc 7 workers (28 cores) | 100% | 466 | 5,084 |

- The cluster speeds up both steps, but the block count changed with the cluster size (8/16/28), so this is not a pure
  worker effect.
- **Spark settings** (4 workers, one setting at a time): 32 shuffle partitions are too few (~15% slower); disk-only
  storage makes scoring ~10% slower; with 8 blocks the busiest executor uses 4.5 GB of its 5 GiB heap, 32 blocks use the
  least memory.
- **The key observation:** in every setup most of the time goes to scoring (full data: 612 s training, 8,781 s
  scoring). That led to 6.6.

### 6.6 Solving the scoring bottleneck

The methods are in 3.4–3.6. Full data, 291,641 users:

![Scoring time](figures/fig_scoring_time.png)

| Setup | Cores | Total scoring | Recall@10 | MAP@10 | Same as exact top 10 |
|---|---|---|---|---|---|
| Laptop, Spark | 10 | 8,781 s | 0.0086 | 0.0058 | |
| Dataproc 7 workers, Spark | 28 | 5,084 s | 0.0085 | 0.0058 | |
| Broadcast, exact (mean of 4) | 4 | 3,827 s | 0.0085 | 0.0058 | 100% |
| Popular 20k (mean of 4) | 4 | 448 s | 0.0085 | 0.0058 | 98.5% |
| **Bounded, exact** | 4 | **234 s** | 0.0085 | 0.0058 | **100%** |

- Bounded scoring is **22×** faster than the 28-core cluster and 18× faster than exact broadcast.
- "Total" includes the shelf filter and the evaluation, as in the Spark measurements (a fair comparison).
- **Training is now the bottleneck:** ALS training takes 48 min on Kaggle on average, 8 min with 7 cluster workers.
  Training scales well on a cluster; scoring is no longer a problem.

![Coverage](figures/fig_coverage.png)

Why popular candidates lose nothing: 98.5% of ALS's recommendations are recent bestsellers anyway. But only 48% of the
books users added are in that list: ALS cannot reach the long tail. That is one of the reasons for the graph method.

### 6.7 Scaling behaviour

![Data size](figures/fig_data_curve.png)

- **Popular candidates grow linearly with the data** (work = users × 20,000). Exact broadcast grows faster because the
  catalog grows too (1.39M books at 10%, 2.34M at 100%). The accuracy is the same at every size.

![Cores](figures/fig_cores.png)

- 1 → 2 cores: 1.4–1.9× faster; 2 → 4 vCPU: no gain (Kaggle's 4 vCPUs are most likely 2 physical cores). **The speed-up
  comes from doing less work, not from cores.**
- Kaggle sessions vary in speed (the same job up to 1.9× slower). Ratios within one session are stable, so we give
  speed-ups within a session. Recall/MAP were identical in every run.

### 6.8 ALS or popularity?

| Full data, paired test | ALS | Popularity | Difference | p |
|---|---|---|---|---|
| Recall@10 | 0.00851 | 0.00938 | −9.3% | 8e−10 |
| MAP@10 | 0.00577 | 0.00537 | +7.5% | 1e−5 |

Popularity finds more books, ALS ranks its hits higher. On the 10% sample the MAP difference is not significant:
**the full data is needed to tell them apart** — one more benefit of making full-data runs cheap.

### 6.9 ALS + popularity mix

With RRF (λ = 0.6, picked on validation): Recall 0.01131, MAP 0.00736; +21% / +37% over popularity, +33% / +28% over
ALS, p < 1e−60, for 94 s of extra work. The two methods are wrong in different places: popularity brings "what is
trending now", ALS "the user's taste".

### 6.10 Graph method: tuning and results

![Graph tuning](figures/fig_graph_tuning.png)

- **Round 1** (pilot 0.0124 → 0.0173, +40%): the biggest gain was **using only the last 50 books**. What someone read in
  the last weeks predicts much better than their whole shelf.
- **Round 2** (→ 0.0210, +21%): α 0.35, β 0.5, half-life 15 books, 400 neighbours, 30k catalog.
- Round 2 gained less on the full data (+2.6% Recall, +6.2% MAP). Settings tuned on a sample transfer only partly;
  tuning stopped once the gain per step fell to 1–4%.

![Accuracy](figures/fig_accuracy.png)

| Full data | Recall@10 | MAP@10 | Distinct books (diversity) |
|---|---|---|---|
| Popularity | 0.00938 | 0.00537 | 71 |
| ALS | 0.00851 | 0.00577 | 9,040 |
| ALS + popularity | 0.01131 | 0.00736 | |
| **Graph (final)** | **0.03056** | **0.02100** | **26,914** |

- Recall is 3.3× popularity's, MAP 3.6× ALS's. All paired tests p ≈ 0 (t = 81–103).
- **Graph + ALS fusion does not help:** validation picked "graph only".
- **Diversity:** 26,914 different books; 3× ALS and 380× popularity.

| Speed, full data | Graph (final) | ALS |
|---|---|---|
| Recent books + shelves (Spark) | 487 s | |
| Model: graph build / ALS training | 216 s | 1,972–2,942 s |
| Scoring + shelf filter | 367 s | 234 s (bounded) |
| **Total** | **1,094 s** | **≈ 2,200–3,200 s** |
| Peak RAM | 16.9 GB | |

![Speed and accuracy](figures/fig_speed_accuracy.png)

### 6.11 Is it just "the next book of the series"?

11% of test books continue a series the user started; 39% of users have at least one.

| Full data | Recall@10 | MAP@10 | Series books among the hits |
|---|---|---|---|
| Popularity | 0.00938 | 0.00537 | 5.7% |
| Series rule (no model) | 0.01965 | 0.01654 | 97% |
| Graph without series books | 0.02094 | 0.01321 | 0% |
| Graph (final) | 0.03056 | 0.02100 | 36.6% |
| **Graph + series rule** | **0.03132** | **0.02197** | |

- **Series are a big part of the signal:** a series rule with no model beats popularity, ALS and the mix.
- **But the graph is not only series:** with every series book removed it still beats popularity by +123% / +146% and
  keeps 78% of its hits. It also beats the series rule (+56% / +27%).
- Graph + series rule gives a small but significant gain (+2.5% / +4.6%, p < 1e−14).

### 6.12 Cold-start users

The 5,636 users with no history get popularity: Recall 0.0215, MAP 0.0259. MAP is ~5× higher than for users with
history: new users follow the trends.

---

## 7. An example: how the model decides for one reader

The final graph setting was rebuilt on the full data (Kaggle, `src/16_explain.py`; the matrix is identical to the
final model: 157,561,745 values). Then real test users were scored, and for every recommendation we computed how much
each recent book contributed and how many readers form that link. For the talk we picked a reader whose books are well
known.

![The graph's walk](figures/fig_example_walk.png)

**The reader:** 71 books on the shelf before 1 September 2017. Among the latest are *Harry Potter and the Order of the
Phoenix* (book 5) and, a little earlier, *The Fault in Our Stars*. In the test period (Sep–Nov) the reader added 35
books.

**The graph's reasoning, step by step:**
1. **Harry Potter 5 → Harry Potter 6.** Of the 40,378 readers with *Order of the Phoenix* among their last 50 books,
   32,559 (81%) also have *Half-Blood Prince*. That gives 73% of its score and puts it at #1. The reader added it.
   (A series continuation: expected, but right.)
2. **The Fault in Our Stars → The Book Thief.** 9,525 of 53,950 readers have both. No series, not the same author: the
   link comes only from co-reading. #7; the reader added it.
3. **The Fault in Our Stars → The Perks of Being a Wallflower.** 10,388 readers in common. #9; the reader added it.
4. **Why don't bestsellers fill the list?** Each book's score is divided by its number of readers to the power β (0.5).
   Popular books such as *The Hunger Games* (69,742 readers) still appear, but the list is made of books close to this
   reader's recent books, not of general bestsellers (compare with popularity's list).

![Graph and popularity lists](figures/fig_example_list.png)

**Comparison:** the reader added 3 of the graph's 10 books and 2 of popularity's (*The Handmaid's Tale*, *1984*).
Popularity's list is the same for everyone; the graph's list follows this reader's recent books (the rest of Harry
Potter, young-adult novels). That the two methods find different books also shows why the mixes help.

**How to tell it in the talk:** "This reader recently read Harry Potter 5 and The Fault in Our Stars. 81% of the
readers of Harry Potter 5 also read book 6; 10 thousand readers of The Fault in Our Stars also read The Perks of Being a
Wallflower. The graph draws these lines, and the reader really adds all three books. The model uses no genre, author
or series information, only who read what together."

**More examples** (same run, `results/explain_interactions_p100_selected_named.md`):
- For a reader of *Truly Madly Guilty*, the graph's #1 was *Big Little Lies* (2,805 readers in common; same author,
  Liane Moriarty, but the model does not know authors). The reader added 4 books from the graph's top 10 and none from
  popularity's.
- For a reader of *Red Rising* (book 1), the graph's #1 was *Golden Son* (book 2) and #5 *Morning Star* (book 3); both
  were added.

---

## 8. Final results

| Method (full data, 291,641 users) | Recall@10 | MAP@10 | vs popularity |
|---|---|---|---|
| Popularity | 0.00938 | 0.00537 | – |
| Implicit ALS | 0.00851 | 0.00577 | −9% / +7% |
| ALS + popularity | 0.01131 | 0.00736 | +21% / +37% |
| **Graph RP3β** | **0.03056** | **0.02100** | **+226% / +291%** |
| Graph + series rule | 0.03132 | 0.02197 | +234% / +309% |

| Job (full data) | Before | After | Gain |
|---|---|---|---|
| Read (group-by) | 260 s (gzip) | 1.72 s (Parquet) | ~150× |
| ALS recommendations for all users | 5,084 s (28-core cluster) | 234 s (4 vCPU, exact) | 22× |
| Best model end to end | – | 1,094 s (graph, 4 vCPU) | ~3× faster than ALS |

**In one sentence:** our best model is both the most accurate and the fastest. The big-data gains came not from "more
machines" but from **doing less, and the right, work**: a columnar format, broadcast + local compute (no shuffle),
pruning with a mathematical bound, and a sparse graph.

---

## 9. Challenges and how we solved them

| Challenge | Solution |
|---|---|
| gzip is not splittable: 11.5 GB read by one task | Convert once to Parquet, partitioned by year |
| Scoring took 90% of the time (Spark's cross join + shuffle + sort) | Broadcast + numpy + argpartition; popular candidates; Cauchy–Schwarz bound |
| Is "only 20k books" fair? | Bounded scoring: exact and faster |
| Google Cloud credit ran out; a new account required a prepayment | Free Kaggle CPU notebooks (no Internet: PySpark installed from a separate dataset) |
| Kaggle speed varies between sessions (up to 1.9×) | Same-session ratios, 3–4 repeats, CPU model recorded, heavy runs alone |
| LSH too slow and approximate | Simpler, exact methods |
| The graph pilot collected all shelves on the driver | Scoring and shelf filter in the workers, matrix broadcast |
| Series ids do not link volumes (Harry Potter 1 and 2 have different ids) | A new series map by (series title, first author) |
| Risk of test leakage | Validation period; signals only if `date_updated` is before the cutoff |

---

## 10. Our findings

1. **The bottleneck may not be where you expect it: measure.** We focused on distributing training; the time was in
   producing recommendations.
2. **The right algorithm beats hardware.** One 4-vCPU machine is 22× faster than a 28-core cluster, with an exact
   result. Going from 2 to 4 cores gained nothing; doing 100× less work did.
3. **Reading, rating and review signals do not help predict shelf additions.** The target behaviour (discovery,
   "to-read") and the signals (reading, judging) are different.
4. **ALS barely beats popularity:** 98.5% of its recommendations are recent bestsellers; it cannot reach the long tail.
5. **Using the graph structure tripled the accuracy,** with no training and in less time. The biggest factor: the
   reader's **recent** books.
6. **Part of the gain is series continuation, but not all of it:** without series books the graph still has more than
   2× popularity's recall.
7. **Tuning on a sample transfers only partly;** some differences were significant only on the full data. Working on
   the full data matters.

---

## 11. Limitations (to say honestly)

- **The new methods were not measured on a real cluster** (Google Cloud required a prepayment). The cluster numbers are
  Spark's scoring from before the credit ran out; the speed-ups were measured on one machine.
- **The graph matrix is built on the driver.** Fine for 1.27 GB; much larger data would need a block-wise sparse
  product in Spark.
- **Kaggle's CPU varies;** absolute times can move, the ratios are robust.
- **Tuning was done on the 10% sample;** it gained less on the full data.
- **Only three weight sets were tried;** but the trend is consistent (all worse).

---

## 12. Likely questions and answers

**Data and evaluation**
- *Why split by time?* The real use is predicting the future from the past; a random split leaks future additions into
  training.
- *Why 1 September?* The data ends on 5 November 2017: two months of test, 4.99 million additions, no January peak.
- *MAP vs Recall?* Recall counts how many we found; MAP also measures at which position we placed them.
- *Why are the numbers so small?* We pick 10 out of 2.34 million books. What matters is the relative difference and its
  significance.
- *Did you tune on the test data?* No; every setting was picked on the July–August validation period.
- *Are the differences significant?* Paired bootstrap and t-test over 291,641 users; for the graph t = 81–103.

**Big data and Spark**
- *Why is Parquet so fast?* Columnar, compressed, splittable and typed; with year partitioning, unneeded folders are
  never read.
- *Why is Spark's method slow?* It cross-joins user and book blocks, shuffles all scores and sorts them. When the rank
  went up 4×, the time went up only 16%: the time is in moving data, not in arithmetic.
- *Why is broadcast fast?* The 300 MB book matrix goes to each worker once; after that everything is local: no network
  traffic and no sorting.
- *Why is bounded scoring exact?* Cauchy–Schwarz: u·v ≤ ‖u‖‖v‖. A book whose upper bound is below the 10th score cannot
  enter the top 10, so it does not need to be scored.
- *Didn't you use a cluster?* We did: 2/4/7 Dataproc workers were measured. After the credit ended we measured the new
  methods on one machine and showed how one machine beats the cluster. For steps that scale, like training, a cluster
  still helps (8 min vs 48 min).
- *Why are 4 cores not faster than 2?* Most likely 4 vCPU = 2 physical cores + hyper-threading.
- *Are the timings reliable?* Repeats within one session vary by 1–8%, so we give speed-ups within one session.
- *Why not LSH?* It kept too many candidates and gave approximate results; bounded scoring is exact and faster.

**Models**
- *What is implicit ALS?* Matrix factorisation that learns 32-dimensional vectors for users and books, treats every book
  not shelved as a low-confidence "no", and is solved in parallel in Spark with alternating least squares.
- *RP3β in one sentence?* "Books read by the people who read your recent books, but not books everyone reads."
- *What do α and β do?* α softens the step probabilities; β penalises popular books.
- *Why no training?* The similarity comes directly from co-reading counts: one sparse matrix product.
- *Why is the graph better than ALS?* ALS summarises each user in 32 numbers: an average taste that drifts towards
  bestsellers. The graph looks directly at the reader's recent books and uses concrete co-reading links.
- *Does it only find series continuations?* No: without series books it still has 2.2× popularity's recall.
- *Did you combine the graph and ALS?* Yes; validation picked "graph only".

---

## 13. Suggested flow for the 12-minute talk

| Minutes | Topic | Main message | Figure |
|---|---|---|---|
| 0–1 | Problem | 228M additions, the next book; why it is big data | `fig_bigdata` |
| 1–2 | Data | Parquet layout, long tail, falling read share | Parquet table, `fig_long_tail` |
| 2–3 | Evaluation | Time split, validation, Recall/MAP | `fig_split` |
| 3–4 | Proposal | Weighted ALS: proposed, measured, did not help | `fig_als`, weights table |
| 4–7 | Scoring bottleneck | 90% scoring → broadcast → popular candidates → bounded scoring | `fig_broadcast`, `fig_bounded`, `fig_scoring_time` |
| 7–8 | Scaling | Data size, cores, cluster | `fig_data_curve`, `fig_cores` |
| 8–10.5 | Graph RP3β | Idea, a real reader, result | `fig_example_walk`, `fig_accuracy` |
| 10.5–11.5 | Check and comparison | Not only series; fast and accurate | `fig_speed_accuracy` |
| 11.5–12 | Findings | Three sentences | `fig_bigdata` |

It helps if each of us presents one part; in the Q&A, the owner of that part answers.

---

## 14. Glossary

| Term | Meaning |
|---|---|
| Implicit feedback | Behaviour (shelving) instead of explicit ratings |
| ALS | Alternating Least Squares: matrix factorisation that solves user and book vectors in turn |
| Rank | The size of the ALS vectors (32) |
| Partition / shuffle / broadcast | See 3.1 |
| Top-K, argpartition | Finding the K largest values without a full sort |
| Cauchy–Schwarz | u·v ≤ ‖u‖‖v‖ |
| RP3β | A three-step random walk with a popularity penalty |
| RRF | Combining two rankings with 1/(60 + rank) |
| Paired bootstrap | A confidence interval from resampling per-user differences |
| Cold start | A user with no history |
| Long tail | A few popular items and very many rare ones |

---

## 15. Who did what

| | Main contributions |
|---|---|
| **Sude** | Spark and Google Cloud setup, first cluster experiments, data download, Parquet conversion, Dataproc scaling runs |
| **Büşra** | Time split, evaluation code, ALS models and tuning; Kaggle setup, fast scoring (broadcast, popular, bounded), data-size curve, core test, significance tests, mix, scaling and tuning the graph on the full data, series check, examples |
| **Gonca** | Exploratory analysis and figures, read benchmark, Spark settings comparison; graph method RP3β pilot (10%, validation + test), Spark/broadcast correctness audit, unit tests |

---

## 16. File map

| What | Where |
|---|---|
| All result tables | `results/RESULTS_KAGGLE.md` |
| Raw measurements | `results/metrics.jsonl`, `metrics_kaggle.jsonl`, `metrics_colab.jsonl` |
| Parquet + split | `src/01_convert_to_parquet.py`, `src/04_split_and_popularity.py`, `src/evaluation.py` |
| ALS + tuning | `src/05_als.py`, `src/06_tune_als.py` |
| Fast scoring | `src/topk.py`, `src/10_fast_scoring.py` |
| Significance, coverage, mix | `src/11_analysis.py`, `src/analysis_statistics.py` |
| Graph | `src/graph.py`, `src/14_graph.py` (pilot: `src/13_graph_rp3b.py`, `src/rp3b_core.py`) |
| Series check | `src/series_map.py`, `src/15_series.py` |
| Explained example | `src/16_explain.py`, `report/explain_figures.py` |
| Kaggle runs | `kaggle/run_kaggle.py`, `kaggle/push.sh` |
| Figures and PDFs | `report/presentation_figures.py`, `report/build_pdfs.sh` |
