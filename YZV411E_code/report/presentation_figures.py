"""Figures for the presentation guides (docs/SUNUM_REHBERI.md, docs/PRESENTATION_GUIDE.md).

Charts use measured numbers copied from the tables of results/RESULTS_KAGGLE.md (each block names its table).
Diagrams explain the methods; the one schematic curve (bounded scoring) says so on the figure.
The example-user figures are drawn by report/explain_figures.py.
Usage: python report/presentation_figures.py
"""
import numpy as np

from figstyle import (AQUA, BLUE, BLUE_D, BLUE_T, GRID, INK, INK2, ORANGE, ORANGE_T, SLATE, SLATE_T,
                      arrow, canvas, card, headline, plt, save)


def bar_labels(ax, bars, fmt, size=14):
    for b in bars:
        w = b.get_width()
        ax.text(w + ax.get_xlim()[1] * 0.012, b.get_y() + b.get_height() / 2, fmt(w), va="center", ha="left",
                fontsize=size, color=INK, fontweight="bold")


def clean_hbar(ax):
    ax.spines["left"].set_visible(False)
    ax.tick_params(axis="y", length=0, labelsize=14, labelcolor=INK)
    ax.grid(axis="x", color=GRID)
    ax.set_axisbelow(True)


# 1. The big-data problem in three rows ----------------------------------------------------------------------
fig, ax = canvas(15, 8.0, 15, 8.0)
for x, t in ((0.2, "Bottleneck"), (5.1, "What we did"), (10.8, "Result")):
    ax.text(x, 6.62, t, fontsize=17, fontweight="bold", color=INK2)
rows = [
    ("Reading", "11.5 GB gzip JSON:\nonly one task can read it",
     "Convert once to columnar Parquet,\n85 partitions, split by year", "260 s → 1.7 s\nper query (150×)"),
    ("Scoring", "6.8 × 10¹¹ user–book scores;\nSpark's built-in step = 90% of time",
     "Broadcast book vectors, score locally,\nprune with a Cauchy–Schwarz bound", "5,084 s → 234 s\n28 cores → 4 cores"),
    ("Modelling", "ALS needs 30–50 min training\nand barely beats popularity",
     "Random walk on the user–book graph:\none sparse matrix product, no training", "3.6× the accuracy\nof ALS, 3× faster"),
]
for k, (name, prob, sol, res) in enumerate(rows):
    y = 4.7 - k * 2.2
    card(ax, 0.1, y, 4.3, 1.8, "", fill=ORANGE_T)
    ax.text(0.35, y + 1.45, name, fontsize=16, fontweight="bold", color=ORANGE, va="center")
    ax.text(0.35, y + 0.68, prob, fontsize=14, color=INK, va="center", linespacing=1.3)
    card(ax, 5.0, y, 5.0, 1.8, sol, fill=BLUE_T, size=14.5)
    card(ax, 10.7, y, 4.2, 1.8, res, fill=BLUE, size=18, color="white", weight="bold")
    arrow(ax, (4.45, y + 0.9), (4.95, y + 0.9), color=INK2)
    arrow(ax, (10.05, y + 0.9), (10.65, y + 0.9), color=INK2)
ax.text(0.1, 7.85, "How we handled the big-data problem", fontsize=21, fontweight="bold", va="top")
ax.text(0.1, 7.3, "228.6M shelf additions · 876K users · 2.36M books", fontsize=15, color=INK2, va="top")
save(fig, "fig_bigdata.png")

# 2. Pipeline ----------------------------------------------------------------------------------------------------
fig, ax = canvas(15, 6.2, 15, 6.2)
stages = [("Raw data", "11.5 GB gzip JSON\n228.6M rows", SLATE),
          ("Parquet", "5.7 GB, columnar\npartitioned by year", BLUE),
          ("Time split", "train < 1 Sep 2017\ntest = Sep – Nov 5", BLUE),
          ("Evaluation", "top 10 per user\nRecall@10, MAP@10", SLATE)]
for k, (t, b, c) in enumerate(stages):
    x = 0.1 + k * 3.75
    card(ax, x, 4.75, 3.25, 0.75, t, fill=c, color="white", size=17, weight="bold", r=0.1)
    card(ax, x, 3.45, 3.25, 1.2, b, fill=BLUE_T if c == BLUE else SLATE_T, size=14.5, r=0.1)
    if k < 3:
        arrow(ax, (x + 3.3, 5.12), (x + 3.7, 5.12), color=INK2)
methods = [("Popularity", "most added in the\nlast 62 days", SLATE, SLATE_T),
           ("Implicit ALS", "matrix factorisation\n+ fast top-10 scoring", ORANGE, ORANGE_T),
           ("ALS + popularity", "rank fusion of\nthe two lists", ORANGE, ORANGE_T),
           ("Graph RP3β", "random walk on the\nuser–book graph", BLUE, BLUE_T),
           ("Series rule", "next unread volume\n(a check)", SLATE, SLATE_T)]
ax.add_patch(plt.Rectangle((0.0, 0.05), 15, 2.65, facecolor="#f8fafc", edgecolor="none"))
ax.text(0.15, 2.45, "Methods, all trained on the same split and scored for the same 291,641 users",
        fontsize=14, color=INK2, fontweight="bold")
for k, (t, b, c, ct) in enumerate(methods):
    x = 0.15 + k * 2.98
    card(ax, x, 1.45, 2.75, 0.68, t, fill=c, color="white", size=15, weight="bold", r=0.1)
    card(ax, x, 0.25, 2.75, 1.1, b, fill=ct, size=13.5, r=0.1)
arrow(ax, (8.5, 3.4), (8.5, 2.75), color=INK2)
arrow(ax, (11.9, 2.75), (11.9, 3.4), color=INK2)
save(fig, "fig_pipeline.png")

# 3. Time split -------------------------------------------------------------------------------------------------
fig, ax = canvas(15, 3.0, 15, 3.0)
segs = [(0, 8.2, "History 2007 – Jun 2017", BLUE_T, INK),
        (8.2, 11.0, "Validation\nJul – Aug 2017", ORANGE_T, INK),
        (11.0, 15, "Test\nSep 1 – Nov 5 2017", BLUE, "white")]
for a, b, t, c, tc in segs:
    card(ax, a + 0.04, 1.1, b - a - 0.08, 1.15, t, fill=c, color=tc, size=16, weight="bold", r=0.08)
ax.plot([11.0, 11.0], [0.75, 2.45], color=INK, lw=2)
ax.text(11.0, 0.45, "cutoff 1 Sep 2017", ha="center", fontsize=14, color=INK, fontweight="bold")
ax.text(0.05, 0.45, "Tuning: learn before Jul 1, predict Jul–Aug.   Final test: learn from all 223.6M rows\n"
        "before Sep 1, predict the 4.99M additions after it (once).", fontsize=13.5, color=INK2, va="center")
ax.set_ylim(0.0, 2.5)
save(fig, "fig_split.png")

# 4. Implicit ALS ----------------------------------------------------------------------------------------------
rng = np.random.default_rng(3)
fig, ax = canvas(15, 6.6, 15, 6.6)
R = rng.random((10, 16)) < 0.16                                        # illustration of a sparse matrix
x0, y0, c = 0.4, 1.5, 0.28
for i in range(10):
    for j in range(16):
        ax.add_patch(plt.Rectangle((x0 + j * c, y0 + (9 - i) * c), c * 0.9, c * 0.9,
                                   facecolor=BLUE if R[i, j] else "#edf2f7", edgecolor="none"))
ax.text(x0 + 8 * c, y0 + 10 * c + 0.3, "Shelf matrix (users × books)", ha="center", fontsize=16, fontweight="bold")
ax.text(x0 + 8 * c, y0 - 0.25, "876K × 2.36M = 2 trillion cells,\nonly 0.011% filled (228M additions)",
        ha="center", va="top", fontsize=14, color=INK)
ax.text(5.35, y0 + 1.4, "≈", fontsize=40, ha="center", va="center", color=INK)
for i in range(10):
    for j in range(3):
        ax.add_patch(plt.Rectangle((6.1 + j * c, y0 + (9 - i) * c), c * 0.9, c * 0.9,
                                   facecolor=ORANGE if (i + j) % 2 else "#f9b48d", edgecolor="none"))
ax.text(6.1 + 1.5 * c, y0 + 10 * c + 0.3, "User vectors", ha="center", fontsize=16, fontweight="bold")
ax.text(6.1 + 1.5 * c, y0 - 0.25, "876K × 32", ha="center", va="top", fontsize=14)
ax.text(7.45, y0 + 1.4, "×", fontsize=34, ha="center", va="center", color=INK)
for i in range(3):
    for j in range(16):
        ax.add_patch(plt.Rectangle((8.0 + j * c, y0 + 0.95 + (2 - i) * c), c * 0.9, c * 0.9,
                                   facecolor=AQUA if (i + j) % 2 else "#7fd6c3", edgecolor="none"))
ax.text(8.0 + 8 * c, y0 + 10 * c + 0.3, "Book vectors", ha="center", fontsize=16, fontweight="bold")
ax.text(8.0 + 8 * c, y0 + 0.75, "32 × 2.36M", ha="center", va="top", fontsize=14)
card(ax, 0.3, 5.35, 14.4, 1.0, "score(user, book) = user vector · book vector   →   the 10 highest unread books "
     "are the recommendations", fill=BLUE_T, size=15.5, weight="bold")
ax.text(0.4, 0.2, "Implicit: a filled cell = shelved (confidence 1 + α), every empty cell is a weak \"no\".\n"
        "Alternating least squares: fix the books and solve each user exactly, then the other way round.",
        fontsize=14, color=INK2, va="bottom")
save(fig, "fig_als.png")

# 5. Spark built-in scoring vs broadcast scoring ---------------------------------------------------------------
fig, ax = canvas(15, 7.2, 15, 7.2)
ax.text(0.1, 6.85, "Spark's built-in scoring", fontsize=18, fontweight="bold", color=ORANGE)
ax.text(7.9, 6.85, "Our broadcast scoring", fontsize=18, fontweight="bold", color=BLUE)
ax.plot([7.55, 7.55], [0.1, 7.0], color=GRID, lw=2)
for k in range(3):
    card(ax, 0.1, 4.95 - k * 0.85, 1.6, 0.68, f"users {k + 1}", fill=ORANGE, color="white", size=13.5,
         weight="bold")
    card(ax, 1.9 + k * 1.75, 5.85, 1.6, 0.62, f"books {k + 1}", fill=ORANGE, color="white", size=13.5,
         weight="bold")
    for j in range(3):
        card(ax, 1.9 + j * 1.75, 4.95 - k * 0.85, 1.6, 0.68, "all pairs", fill=ORANGE_T, size=13)
card(ax, 0.1, 1.85, 7.0, 0.8, "1.  Cross join every user block with every book block", fill=SLATE_T, size=14.5,
     ha="left", pad=0.2)
card(ax, 0.1, 0.95, 7.0, 0.8, "2.  Shuffle all the scores over the network", fill=SLATE_T, size=14.5, ha="left",
     pad=0.2)
card(ax, 0.1, 0.05, 7.0, 0.8, "3.  Sort each block to get the top 10", fill=SLATE_T, size=14.5, ha="left", pad=0.2)
ax.text(0.1, 3.05, "~90% of the total run time", fontsize=15, fontweight="bold", color=ORANGE, va="center")
card(ax, 9.55, 5.85, 3.7, 0.8, "book vectors (300 MB)", fill=BLUE, color="white", size=15, weight="bold")
for k in range(3):
    x = 7.85 + k * 2.4
    arrow(ax, (11.4, 5.8), (x + 1.05, 4.65), color=BLUE, lw=2.4)
    card(ax, x, 2.75, 2.15, 1.85, f"worker {k + 1}\nits users ×\nall books", fill=BLUE_T, size=14)
ax.text(11.4, 5.15, "sent once", fontsize=14, color=BLUE_D, fontweight="bold", ha="center",
        bbox=dict(boxstyle="round,pad=0.2", facecolor="white", edgecolor="none"))
card(ax, 7.85, 1.45, 7.05, 0.95, "numpy matrix product, top 10 by argpartition", fill=SLATE_T,
     size=14.5)
card(ax, 7.85, 0.2, 7.05, 0.95, "no shuffle, no sort, shelf filter inside the worker", fill=BLUE, color="white",
     size=15, weight="bold")
save(fig, "fig_broadcast.png")

# 6. Bounded scoring (schematic curve) -------------------------------------------------------------------------
fig = plt.figure(figsize=(15, 6.6))
ax = fig.add_axes([0.06, 0.12, 0.55, 0.72])
x = np.linspace(0, 1, 400)
length = 0.15 + 0.85 * np.exp(-6 * x)                                 # schematic: lengths sorted, longest first
thr = 0.55
cut = x[np.argmin(np.abs(length - thr))]
ax.fill_between(x[x <= cut], 0, length[x <= cut], color=BLUE)
ax.fill_between(x[x >= cut], 0, length[x >= cut], color="#dbe3ec")
ax.plot(x, length, color=INK, lw=2)
ax.axhline(thr, color=ORANGE, lw=3)
ax.text(0.99, thr + 0.03, "s₁₀ / ‖u‖", color=ORANGE, fontsize=18, fontweight="bold", ha="right")
ax.text(cut / 2, 0.22, "scored", color="white", fontsize=17, fontweight="bold", ha="center")
ax.text(0.6, 0.06, "skipped: cannot reach the top 10", color=INK, fontsize=15, fontweight="bold", ha="center")
ax.set_xlim(0, 1)
ax.set_ylim(0, 1.05)
ax.set_xticks([])
ax.set_yticks([])
ax.set_xlabel("2.32M rare books, sorted by vector length ‖v‖ (longest first)", fontsize=14, color=INK)
ax.set_ylabel("vector length ‖v‖", fontsize=14, color=INK)
ax.set_title("Rare books: only a short prefix can matter (schematic)", fontsize=17)
side = fig.add_axes([0.64, 0.08, 0.35, 0.8])
side.axis("off")
side.set_xlim(0, 10)
side.set_ylim(0, 10)
card(side, 0, 7.6, 10, 2.1, "Step 1  Score the 20,000 popular books.\ns₁₀ = the user's 10th best score",
     fill=BLUE_T, size=15, ha="left", pad=0.35)
card(side, 0, 4.6, 10, 2.6, "Step 2  Cauchy–Schwarz:  u·v ≤ ‖u‖·‖v‖\nIf ‖v‖ ≤ s₁₀ / ‖u‖, book v can never\nbeat the "
     "10th score: skip it", fill=BLUE_T, size=15, ha="left", pad=0.35)
card(side, 0, 1.4, 10, 2.8, "Exact top 10 for every user\n1,384 rare books scored per user\n(0.06% of the rare "
     "books)", fill=BLUE, color="white", size=16, weight="bold", ha="left", pad=0.35)
save(fig, "fig_bounded.png")

# 7. Scoring time, full data (RESULTS_KAGGLE.md, main table: Total scoring) ------------------------------------
labels = ["Laptop, Spark built-in\n10 cores", "Dataproc cluster, Spark built-in\n7 workers, 28 cores",
          "Broadcast, exact\n1 machine, 4 vCPU", "Popular-20k candidates\n1 machine, 4 vCPU",
          "Bounded, exact\n1 machine, 4 vCPU"]
vals = [8781, 5084, 3827, 448, 234]
fig, ax = plt.subplots(figsize=(14, 6.2))
ax.set_xlim(0, 10200)
bars = ax.barh(range(5)[::-1], vals, color=[SLATE, SLATE, ORANGE, AQUA, BLUE], height=0.66)
ax.set_yticks(range(5)[::-1], labels)
clean_hbar(ax)
bar_labels(ax, bars, lambda v: f"{v:,.0f} s")
ax.text(1300, 0, "← 22× faster than the 28-core cluster", va="center", fontsize=15, color=BLUE_D,
        fontweight="bold")
ax.set_xlabel("seconds to recommend 10 books to all 291,641 users (incl. shelf filter and evaluation)")
headline(fig, "Scoring on the full data: one machine beats the cluster",
         "Same Recall@10 (0.0085) and MAP@10 (0.0058) in every row", y=0.98)
save(fig, "fig_scoring_time.png")

# 8. Coverage of the popular list (RESULTS_KAGGLE.md, "Why the popular list loses nothing") -------------------
N = [1000, 5000, 10000, 20000, 50000, 100000]
als10 = [73.0, 90.8, 95.2, 98.5, 99.6, 99.9]
tests = [15.7, 31.7, 39.5, 48.3, 61.2, 71.1]
fig, ax = plt.subplots(figsize=(12, 5.8))
ax.plot(N, als10, color=ORANGE, lw=3.5, marker="o", ms=10, mec="white", mew=2)
ax.plot(N, tests, color=SLATE, lw=3.5, marker="o", ms=10, mec="white", mew=2)
ax.set_xscale("log")
ax.set_xticks(N, ["1k", "5k", "10k", "20k", "50k", "100k"])
ax.minorticks_off()
ax.set_ylim(0, 108)
ax.set_ylabel("% inside the N most-added books")
ax.set_xlabel("N most-added books in the 62 days before the cutoff (out of 2.34M)")
ax.grid(axis="y", color=GRID)
ax.axvline(20000, color=BLUE, lw=2, ls=(0, (4, 3)))
ax.text(21500, 4, "our cut: 20k books = 0.85%", color=BLUE_D, fontsize=14, fontweight="bold")
ax.text(18500, 101.5, "98.5%", ha="right", fontsize=16, fontweight="bold", color=INK)
ax.text(18500, 51.5, "48.3%", ha="right", fontsize=16, fontweight="bold", color=INK)
ax.text(110000, 99.9, "of ALS's own top 10", va="center", fontsize=15, color=ORANGE, fontweight="bold")
ax.text(110000, 71.1, "of the books users\nreally added", va="center", fontsize=15, color=SLATE, fontweight="bold")
ax.set_xlim(800, 700000)
headline(fig, "ALS recommends almost only recent bestsellers",
         "Scoring only the 20k most-added books loses nothing for ALS, but half of what users add lies outside",
         y=0.98)
save(fig, "fig_coverage.png")

# 9. Data-size curve (RESULTS_KAGGLE.md, "Data-size curve": total scoring, mean of 3) --------------------------
pct = [10, 25, 50, 100]
bro = [392, 1114, 2544, 3735]
pop = [73, 150, 300, 433]
fig, ax = plt.subplots(figsize=(12, 5.8))
ax.plot(pct, bro, color=ORANGE, lw=3.5, marker="o", ms=10, mec="white", mew=2)
ax.plot(pct, pop, color=BLUE, lw=3.5, marker="o", ms=10, mec="white", mew=2)
ax.text(104, bro[-1], "exact broadcast\nusers × all books", va="center", fontsize=15, color=ORANGE,
        fontweight="bold")
ax.text(104, pop[-1] + 150, "popular-20k\nusers × 20,000 books", va="center", fontsize=15, color=BLUE,
        fontweight="bold")
for p_, b_, q_ in zip(pct, bro, pop):
    ax.text(p_, b_ + 170, f"{b_:,}", ha="center", fontsize=13.5, color=INK, fontweight="bold")
    ax.text(p_, q_ - 300, f"{q_:,}", ha="center", fontsize=13.5, color=INK, fontweight="bold")
ax.set_xticks(pct, ["10%\n28.7k users", "25%\n72.4k", "50%\n145.3k", "100%\n291.6k"])
ax.set_xlim(2, 135)
ax.set_ylim(-450, 4300)
ax.set_ylabel("scoring time, seconds")
ax.grid(axis="y", color=GRID)
headline(fig, "More data: popular candidates grow linearly, exact scoring faster",
         "10% → 50% of users: popular-20k takes 4.1× the time, broadcast 6.5× (the catalog grows too)", y=0.98)
save(fig, "fig_data_curve.png")

# 10. Core scaling (RESULTS_KAGGLE.md, "Core scaling": total seconds, 10% job) ---------------------------------
cores = ["1 core", "2 cores", "4 vCPU"]
data = {"Exact broadcast": ([667, 356, 314], ORANGE), "Popular-20k": ([133, 77, 79], AQUA),
        "Bounded, exact": ([67, 42, 43], BLUE)}
fig, ax = plt.subplots(figsize=(12, 5.6))
w = 0.27
for k, (name, (v, col)) in enumerate(data.items()):
    xs = [i + (k - 1) * w for i in range(3)]
    ax.bar(xs, v, width=w - 0.03, color=col, label=name)
    for xi, vi in zip(xs, v):
        ax.text(xi, vi + 10, str(vi), ha="center", fontsize=14, color=INK, fontweight="bold")
ax.set_xticks(range(3), cores, fontsize=15, color=INK)
ax.tick_params(axis="x", length=0)
ax.set_ylabel("seconds (10% sample, 28,725 users)")
ax.legend(loc="upper right", fontsize=14)
ax.grid(axis="y", color=GRID)
ax.set_axisbelow(True)
headline(fig, "Cores help a little, the method helps a lot",
         "1 → 2 cores: 1.4–1.9× faster.  2 → 4 vCPU: no gain.  Bounded vs broadcast: 7–10× on every core count",
         y=0.98)
save(fig, "fig_cores.png")

# 11. Graph tuning steps (RESULTS_KAGGLE.md, round 1 and round 2 tables, validation MAP@10) -------------------
steps = ["Gonca's\npilot", "200\nneighbours", "last 50\nbooks only", "recent books\nweigh more",
         "start from\nany book", "α 0.35\nβ 0.5", "half-life\n15 books", "400\nneighbours", "30k\ncatalog"]
vals = [0.0124, 0.0128, 0.0156, 0.0171, 0.0173, 0.0197, 0.0205, 0.0208, 0.0210]
fig, ax = plt.subplots(figsize=(14, 6.0))
x = range(len(steps))
ax.bar(list(x), vals, color=[SLATE] + [BLUE] * 4 + [AQUA] * 4, width=0.66)
for xi, v in zip(x, vals):
    ax.text(xi, v + 0.0003, f"{v:.4f}", ha="center", fontsize=13.5, color=INK, fontweight="bold")
ax.set_xticks(list(x), steps, fontsize=13, color=INK)
ax.tick_params(axis="x", length=0)
ax.set_ylim(0, 0.0245)
ax.set_ylabel("validation MAP@10")
ax.grid(axis="y", color=GRID)
ax.set_axisbelow(True)
ax.text(2.5, 0.0228, "Round 1: +40%", ha="center", color=BLUE_D, fontsize=16, fontweight="bold")
ax.text(6.5, 0.0228, "Round 2: +21%", ha="center", color=AQUA, fontsize=16, fontweight="bold")
headline(fig, "Graph tuning: the user's recent books matter most",
         "One setting changed at a time, chosen on the validation period (10% sample), never on the test set", y=0.98)
save(fig, "fig_graph_tuning.png")

# 12. Accuracy, full test set (RESULTS_KAGGLE.md: mix; graph round 2; series check) ---------------------------
names = ["Popularity", "Implicit ALS", "ALS + popularity", "Graph RP3β", "Graph + series rule"]
rec = [0.00938, 0.00851, 0.01131, 0.03056, 0.03132]
mapk = [0.00537, 0.00577, 0.00736, 0.02100, 0.02197]
cols = [SLATE, ORANGE, ORANGE, BLUE, BLUE_D]
fig, axs = plt.subplots(1, 2, figsize=(15, 5.4), sharey=True)
for a, v, t, xm in ((axs[0], rec, "Recall@10", 0.038), (axs[1], mapk, "MAP@10", 0.027)):
    a.set_xlim(0, xm)
    bars = a.barh(range(5)[::-1], v, color=cols, height=0.64)
    a.set_yticks(range(5)[::-1], names)
    clean_hbar(a)
    bar_labels(a, bars, lambda q: f"{q:.4f}")
    a.set_title(t, fontsize=17)
    a.set_xticks([])
    a.spines["bottom"].set_visible(False)
fig.tight_layout(rect=(0, 0, 1, 0.86))
headline(fig, "Full test set, 291,641 users: the graph finds 3.3× more of the books users added",
         "Graph vs popularity, ALS and the mix: paired tests over all users, p ≈ 0", y=0.93)
save(fig, "fig_accuracy.png")

# 13. Speed vs accuracy (end to end, full data, one 4-vCPU Kaggle machine) ------------------------------------
pts = [("Implicit ALS", 3176, 0.00577, ORANGE, (-90, -0.0016), "right"),
       ("ALS + popularity", 3270, 0.00736, ORANGE, (0, 0.0015), "center"),
       ("Graph, round 1", 623, 0.01977, BLUE, (0, -0.0016), "center"),
       ("Graph, final", 1094, 0.02100, BLUE, (110, 0.0012), "left")]
fig, ax = plt.subplots(figsize=(12, 6.0))
ax.axhline(0.00537, color=SLATE, lw=2, ls=(0, (4, 3)))
ax.text(80, 0.00537 + 0.0006, "popularity", fontsize=14, color=SLATE, fontweight="bold")
for t, x_, y_, c, (dx, dy), ha in pts:
    ax.scatter(x_, y_, s=260, color=c, edgecolor="white", linewidth=2.5, zorder=3)
    ax.text(x_ + dx, y_ + dy, t, fontsize=15, color=c, fontweight="bold", ha=ha, va="center")
ax.annotate("", xy=(1300, 0.0198), xytext=(2950, 0.0105),
            arrowprops=dict(arrowstyle="-|>", color=BLUE_D, lw=2.5, mutation_scale=22))
ax.text(2200, 0.0170, "3× faster\n3.6× more accurate", fontsize=16, color=BLUE_D, fontweight="bold", ha="left")
ax.set_xlim(0, 3800)
ax.set_ylim(0, 0.025)
ax.set_xlabel("end-to-end seconds on one 4-vCPU machine (model + top 10 for 291,641 users)")
ax.set_ylabel("MAP@10")
ax.grid(color=GRID)
headline(fig, "Better and faster at the same time",
         "ALS = training + exact bounded scoring; graph = build + scoring, no training", y=0.98)
save(fig, "fig_speed_accuracy.png")

# 14. EDA: additions per month and read rate (results/eda_interactions/per_month.csv) ---------------------------
import csv
from pathlib import Path

EDA = Path(__file__).resolve().parents[1] / "results" / "eda_interactions"
rows_ = [r for r in csv.DictReader(open(EDA / "per_month.csv")) if "2009-01" <= r["month"] < "2017-11"]
xs = np.arange(len(rows_))
adds = np.array([int(r["adds"]) for r in rows_]) / 1e6
rr_ = np.array([float(r["read_rate"]) for r in rows_]) * 100
fig, (a1, a2) = plt.subplots(2, 1, figsize=(14, 7.6), sharex=True, gridspec_kw=dict(height_ratios=[3, 2], hspace=0.25))
a1.fill_between(xs, adds, color=BLUE, alpha=0.18)
a1.plot(xs, adds, color=BLUE, lw=2.5)
a1.set_ylabel("additions per month (M)")
a1.grid(axis="y", color=GRID)
a2.plot(xs, rr_, color=ORANGE, lw=3)
a2.set_ylabel("already read (%)")
a2.set_ylim(0, 100)
a2.grid(axis="y", color=GRID)
years = [i for i, r in enumerate(rows_) if r["month"].endswith("-01")]
a2.set_xticks(years, [rows_[i]["month"][:4] for i in years])
for a in (a1, a2):
    a.axvspan(len(rows_) - 2.5, len(rows_) - 0.5, color=SLATE, alpha=0.15)
a1.text(len(rows_) - 3, adds.max() * 0.97, "test period", ha="right", fontsize=14, color=INK, fontweight="bold")
jan = [i for i in years if rows_[i]["month"] >= "2013"]
a1.scatter(jan, adds[jan], s=70, color=BLUE_D, zorder=3)
a1.text(jan[1] - 1, adds[jan[1]] + 0.15, "every January peaks", ha="right", fontsize=14, color=BLUE_D,
        fontweight="bold")
a2.text(len(rows_) - 1, rr_[-1] - 14, f"{rr_[-1]:.0f}%", ha="right", fontsize=15, color=ORANGE, fontweight="bold")
a2.text(4, rr_[4] - 16, f"{rr_[4]:.0f}%", ha="left", fontsize=15, color=ORANGE, fontweight="bold")
headline(fig, "About 3 million shelf additions a month, and most new ones are not read yet",
         "Recent additions are mostly \"to-read\": reading signals are weak for what we predict", y=0.97)
save(fig, "fig_eda_months.png")

# 15. EDA: long tail (results/eda_interactions/activity_hist_*.csv) --------------------------------------------
fig, ax = plt.subplots(figsize=(12, 6.0))
for key, name, col in (("book_id", "books", BLUE), ("user_id", "users", ORANGE)):
    h = sorted(((int(r["n"]), int(r["k"])) for r in csv.DictReader(open(EDA / f"activity_hist_{key}.csv"))),
               reverse=True)
    n = np.array([a for a, _ in h], float)
    k = np.array([b for _, b in h], float)
    ent = np.cumsum(k) / k.sum() * 100
    inter = np.cumsum(n * k) / (n * k).sum() * 100
    ax.plot(ent, inter, color=col, lw=3.5)
    y1 = np.interp(1.0, ent, inter)
    ax.scatter([1.0], [y1], s=90, color=col, zorder=3, edgecolor="white", linewidth=2)
    ax.text(0.8 if key == "book_id" else 1.25, y1 + (5 if key == "book_id" else -7),
            f"top 1% of {name}: {y1:.0f}% of all additions", fontsize=15, color=col, fontweight="bold",
            ha="right" if key == "book_id" else "left")
ax.set_xscale("log")
ax.set_xlim(0.01, 100)
ax.set_ylim(0, 102)
ax.set_xticks([0.01, 0.1, 1, 10, 100], ["top 0.01%", "top 0.1%", "top 1%", "top 10%", "all"])
ax.minorticks_off()
ax.set_ylabel("share of all 228.6M additions (%)")
ax.grid(color=GRID)
headline(fig, "A few books get most of the activity (long tail)",
         "Why popularity is a strong baseline, and why some ALS blocks become very large", y=0.98)
save(fig, "fig_long_tail.png")
