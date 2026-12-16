"""Figures for the presentation guide (docs/SUNUM_REHBERI.md, docs/PRESENTATION_GUIDE.md).

The numbers are copied from the tables of results/RESULTS_KAGGLE.md (each block names its table), so the figures
show measured values only. The example-user figures (from results/explain_interactions_p100_named.json) are drawn
by report/explain_figures.py.
Writes PNGs to docs/figures/. Usage: python report/presentation_figures.py
"""
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

OUT = Path(__file__).resolve().parents[1] / "docs" / "figures"
OUT.mkdir(parents=True, exist_ok=True)

# reference palette (validated default slots), gray for context
BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"
GRAY, LIGHT, INK, INK2 = "#a3a3a3", "#e6e6e6", "#191919", "#666666"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 11, "axes.edgecolor": "#bdbdbd",
                     "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2, "axes.spines.top": False,
                     "axes.spines.right": False, "axes.titleweight": "bold", "axes.titlesize": 13,
                     "axes.titlelocation": "left", "figure.dpi": 100, "savefig.dpi": 200,
                     "savefig.bbox": "tight", "savefig.facecolor": "white"})


def save(fig, name):
    fig.savefig(OUT / name)
    plt.close(fig)
    print("wrote", OUT / name)


def hbars(ax, labels, values, colors, fmt, xmax=None):
    y = range(len(labels))[::-1]
    ax.barh(list(y), values, color=colors, height=0.62, edgecolor="white", linewidth=2)
    ax.set_yticks(list(y), labels)
    ax.tick_params(axis="y", length=0)
    ax.grid(axis="x", color=LIGHT, linewidth=0.8)
    ax.set_axisbelow(True)
    top = xmax or max(values) * 1.18
    ax.set_xlim(0, top)
    for yi, v in zip(y, values):
        ax.text(v + top * 0.01, yi, fmt(v), va="center", ha="left", color=INK, fontsize=10)


# 1. Pipeline -------------------------------------------------------------------------------------------------
def box(ax, x, y, w, h, title, body, color):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.06",
                                facecolor="white", edgecolor=color, linewidth=2))
    ax.text(x + w / 2, y + h - 0.16, title, ha="center", va="top", fontsize=11.5, fontweight="bold", color=INK)
    ax.text(x + w / 2, y + h - 0.52, body, ha="center", va="top", fontsize=9.5, color=INK2, linespacing=1.35)


def arrow(ax, a, b, color=GRAY):
    ax.add_patch(FancyArrowPatch(a, b, arrowstyle="-|>", mutation_scale=16, color=color, linewidth=1.6))


fig, ax = plt.subplots(figsize=(13, 5.0))
ax.set_xlim(0, 13)
ax.set_ylim(0, 5.0)
ax.axis("off")
box(ax, 0.1, 2.9, 2.9, 1.9, "Raw data", "11.5 GB gzip JSON\n228.6M shelf additions\n876K users, 2.36M books\n(gzip: one task reads it)", GRAY)
box(ax, 3.4, 2.9, 2.9, 1.9, "Parquet", "one-time conversion\n5.7 GB, 85 partitions\nby year of date_added\n~150x faster group-by", BLUE)
box(ax, 6.7, 2.9, 2.9, 1.9, "Time split", "train before 2017-09-01\ntest: Sep 1 - Nov 5 2017\nvalidation: Jul - Aug 2017\nusers 10 / 25 / 50 / 100%", BLUE)
box(ax, 10.0, 2.9, 2.9, 1.9, "Evaluation", "same for every method:\nshelf filter, top 10,\nRecall@10, MAP@10,\npaired tests", GRAY)
arrow(ax, (3.0, 3.85), (3.4, 3.85))
arrow(ax, (6.3, 3.85), (6.7, 3.85))
methods = [("Popularity", "most added in the\nlast 62 days", GRAY),
           ("Implicit ALS", "rank 32, \u03b1 10\n+ fast top-K scoring", ORANGE),
           ("ALS + popularity", "weighted reciprocal\nrank fusion", ORANGE),
           ("Graph RP3\u03b2", "3-step random walk,\nbook-book matrix", BLUE),
           ("Series rule", "next unread volume\n(checks the graph)", GRAY)]
ax.add_patch(FancyBboxPatch((0.0, 0.1), 12.95, 1.95, boxstyle="round,pad=0,rounding_size=0.1",
                            facecolor="#f6f6f6", edgecolor="none"))
for k, (t, b, c) in enumerate(methods):
    box(ax, 0.15 + k * 2.57, 0.2, 2.35, 1.45, t, b, c)
ax.text(0.2, 1.78, "Methods, all on the same split and users", fontsize=10, color=INK2, style="italic")
arrow(ax, (8.15, 2.9), (8.15, 2.08))
arrow(ax, (11.45, 2.08), (11.45, 2.9))
save(fig, "fig_pipeline.png")

# 2. Time split ------------------------------------------------------------------------------------------------
fig, ax = plt.subplots(figsize=(11, 1.9))
ax.set_xlim(0, 100)
ax.set_ylim(0, 1)
ax.axis("off")
segs = [(0, 55, "History 2007 - Jun 2017", "#cfe2f8", INK),
        (55, 74, "Validation (tuning)\nJul - Aug 2017", "#fde0cf", INK),
        (74, 100, "Test (used once)\nSep 1 - Nov 5 2017", BLUE, "white")]
for a, b, t, c, tc in segs:
    ax.add_patch(plt.Rectangle((a + 0.2, 0.35), b - a - 0.4, 0.4, facecolor=c, edgecolor="none"))
    ax.text((a + b) / 2, 0.55, t, ha="center", va="center", fontsize=10, color=tc)
ax.annotate("cutoff 2017-09-01", (74, 0.33), (74, 0.05), ha="center", fontsize=10, color=INK,
            arrowprops=dict(arrowstyle="-", color=INK))
ax.text(0, 0.92, "Tuning: learn from rows before Jul 1, predict Jul - Aug. Final test: learn from all 223.6M rows before Sep 1, predict the 4.99M additions after it.",
        fontsize=10, color=INK2)
save(fig, "fig_split.png")

# 3. Scoring time, full data (RESULTS_KAGGLE.md, main table: Total scoring) ------------------------------------
labels = ["Laptop M4, Spark built-in\n(10 cores)", "Dataproc cluster, Spark built-in\n(7 workers, 28 cores)",
          "Broadcast scoring, exact\n(Kaggle, 4 vCPU)", "Popular-20k candidates\n(Kaggle, 4 vCPU)",
          "Bounded scoring, exact\n(Kaggle, 4 vCPU)"]
vals = [8781, 5084, 3827, 448, 234]
fig, ax = plt.subplots(figsize=(10, 4.2))
hbars(ax, labels, vals, [GRAY, GRAY, ORANGE, ORANGE, BLUE],
      lambda v: f"{v:,} s", xmax=10000)
ax.set_xlabel("Seconds to recommend 10 books to all 291,641 test users (incl. shelf filter + evaluation)")
ax.set_title("Top-10 scoring on the full data: same Recall/MAP, exact method 22x faster than the cluster")
save(fig, "fig_scoring_time.png")

# 4. Coverage of the popular list (RESULTS_KAGGLE.md, "Why the popular list loses nothing") -------------------
N = [1000, 5000, 10000, 20000, 50000, 100000]
als10 = [73.0, 90.8, 95.2, 98.5, 99.6, 99.9]
tests = [15.7, 31.7, 39.5, 48.3, 61.2, 71.1]
fig, ax = plt.subplots(figsize=(8.5, 4.3))
ax.plot(N, als10, color=ORANGE, lw=2, marker="o", ms=7, mec="white", mew=2)
ax.plot(N, tests, color=INK2, lw=2, marker="o", ms=7, mec="white", mew=2)
ax.set_xscale("log")
ax.set_xticks(N, ["1k", "5k", "10k", "20k", "50k", "100k"])
ax.set_ylim(0, 105)
ax.set_ylabel("% inside the N most-added books")
ax.set_xlabel("N most-added books in the 62 days before the cutoff (of 2.34M)")
ax.grid(axis="y", color=LIGHT)
ax.axvline(20000, color=GRAY, lw=1, ls=(0, (3, 3)))
ax.text(100000, als10[-1] - 6, "ALS's own top 10", color=INK, ha="right", fontsize=10.5)
ax.text(100000, tests[-1] - 9, "books users really added (test)", color=INK, ha="right", fontsize=10.5)
ax.annotate("98.5%", (20000, 98.5), (12500, 84), fontsize=10.5, color=INK, arrowprops=dict(arrowstyle="-", color=GRAY))
ax.annotate("48.3%", (20000, 48.3), (30000, 34), fontsize=10.5, color=INK, arrowprops=dict(arrowstyle="-", color=GRAY))
ax.set_title("ALS recommends almost only recent bestsellers (0.85% of the catalog)")
save(fig, "fig_coverage.png")

# 5. Data-size curve (RESULTS_KAGGLE.md, "Data-size curve": total scoring, mean seconds) ----------------------
pct = [10, 25, 50, 100]
bro = [392, 1114, 2544, 3735]
pop = [73, 150, 300, 433]
fig, ax = plt.subplots(figsize=(8.5, 4.3))
ax.plot(pct, bro, color=ORANGE, lw=2, marker="o", ms=7, mec="white", mew=2)
ax.plot(pct, pop, color=BLUE, lw=2, marker="o", ms=7, mec="white", mew=2)
ax.text(101, bro[-1], "  exact broadcast\n  (users x all books)", va="center", fontsize=10, color=INK)
ax.text(101, pop[-1], "  popular-20k\n  (users x 20,000 books)", va="center", fontsize=10, color=INK)
ax.set_xticks(pct, ["10%", "25%", "50%", "100%"])
ax.set_xlabel("User sample (28.7k / 72.4k / 145.3k / 291.6k test users)")
ax.set_xlim(5, 135)
ax.set_ylabel("Scoring time, seconds (mean of 3)")
ax.grid(axis="y", color=LIGHT)
ax.set_title("Scaling with data size: popular candidates grow linearly")
save(fig, "fig_data_curve.png")

# 6. Accuracy, full test set (RESULTS_KAGGLE.md: ALS+popularity mix; graph round 2; series check) ------------
names = ["Popularity", "Implicit ALS", "ALS + popularity mix", "Series rule (no model)",
         "Graph without series books", "Graph RP3\u03b2 (final)", "Graph + series rule"]
rec = [0.00938, 0.00851, 0.01131, 0.01965, 0.02094, 0.03056, 0.03132]
mapk = [0.00537, 0.00577, 0.00736, 0.01654, 0.01321, 0.02100, 0.02197]
cols = [GRAY, ORANGE, ORANGE, GRAY, AQUA, BLUE, BLUE]
fig, axs = plt.subplots(1, 2, figsize=(13, 4.4), sharey=True)
hbars(axs[0], names, rec, cols, lambda v: f"{v:.4f}", xmax=0.039)
hbars(axs[1], names, mapk, cols, lambda v: f"{v:.4f}", xmax=0.0275)
axs[0].set_title("Recall@10")
axs[1].set_title("MAP@10")
axs[1].tick_params(axis="y", labelleft=False)
fig.suptitle("Full test set, 291,641 users: the graph finds 3.3x more of the added books than popularity",
             x=0.01, ha="left", fontweight="bold", fontsize=13)
fig.tight_layout()
save(fig, "fig_accuracy.png")

# 7. Speed vs accuracy (end to end, full data, one 4-vCPU Kaggle machine) ------------------------------------
# ALS: solo run (training 2,942 s + bounded scoring 234 s); mix adds the 94 s fusion; graph rounds 1 and 2.
pts = [("Implicit ALS\n(train + bounded scoring)", 3176, 0.00577, ORANGE),
       ("ALS + popularity mix", 3270, 0.00736, ORANGE),
       ("Graph round 1", 623, 0.01977, BLUE),
       ("Graph round 2 (final)", 1094, 0.02100, BLUE)]
fig, ax = plt.subplots(figsize=(8.5, 4.6))
for t, x, y, c in pts:
    ax.scatter(x, y, s=120, color=c, edgecolor="white", linewidth=2, zorder=3)
    dy = {"ALS + popularity mix": 0.0012, "Graph round 1": -0.0012}.get(t, 0.0009 if "Graph" in t else -0.0016)
    ax.text(x - 60 if x > 2000 else x + 70, y + dy, t, fontsize=10, color=INK, va="center",
            ha="right" if x > 2000 else "left")
ax.axhline(0.00537, color=GRAY, lw=1, ls=(0, (3, 3)))
ax.text(60, 0.00537 + 0.0005, "popularity MAP", ha="left", fontsize=9.5, color=INK2)
ax.set_xlim(0, 3800)
ax.set_ylim(0, 0.024)
ax.set_xlabel("End-to-end seconds on one 4-vCPU machine (model + top 10 for 291,641 users)")
ax.set_ylabel("MAP@10")
ax.grid(color=LIGHT)
ax.set_title("Better and faster: the graph is ~3x faster and 3.6x more accurate than ALS")
save(fig, "fig_speed_accuracy.png")

# 8. Graph tuning steps (RESULTS_KAGGLE.md, round 1 and round 2 tables, validation MAP@10) --------------------
steps = ["Pilot\n(\u03b1 .5, \u03b2 .6)", "200\nneighbours", "last 50\nbooks", "recency\ndecay 30", "walk from\nany book",
         "\u03b1 .35\n\u03b2 .5", "decay\n15", "400\nneighbours", "30k\ncatalog"]
vals = [0.0124, 0.0128, 0.0156, 0.0171, 0.0173, 0.0197, 0.0205, 0.0208, 0.0210]
fig, ax = plt.subplots(figsize=(11, 4.3))
x = range(len(steps))
ax.bar(list(x), vals, color=[GRAY] + [BLUE] * 4 + [AQUA] * 4, width=0.62, edgecolor="white", linewidth=2)
for xi, v in zip(x, vals):
    ax.text(xi, v + 0.0003, f"{v:.4f}", ha="center", fontsize=9.5, color=INK)
ax.set_xticks(list(x), steps, fontsize=9.5)
ax.tick_params(axis="x", length=0)
ax.set_ylim(0, 0.024)
ax.set_ylabel("Validation MAP@10 (10% sample)")
ax.grid(axis="y", color=LIGHT)
ax.set_axisbelow(True)
ax.text(2.5, 0.0225, "Round 1: +40%", ha="center", color=INK, fontsize=10.5)
ax.text(6.5, 0.0225, "Round 2: +21%", ha="center", color=INK, fontsize=10.5)
ax.set_title("Graph tuning, one setting at a time: recent books matter most")
save(fig, "fig_graph_tuning.png")

# 9. Core scaling (RESULTS_KAGGLE.md, "Core scaling": total seconds, 10% job) --------------------------------
cores = ["1 core", "2 cores", "4 vCPU"]
data = {"Exact broadcast": [667, 356, 314], "Popular-20k": [133, 77, 79], "Bounded (exact)": [67, 42, 43]}
fig, ax = plt.subplots(figsize=(8.5, 4.0))
w = 0.26
for k, (name, v) in enumerate(data.items()):
    xs = [i + (k - 1) * w for i in range(3)]
    ax.bar(xs, v, width=w - 0.03, color=[ORANGE, AQUA, BLUE][k], label=name, edgecolor="white", linewidth=1.5)
    for xi, vi in zip(xs, v):
        ax.text(xi, vi + 8, str(vi), ha="center", fontsize=9, color=INK)
ax.set_xticks(range(3), cores)
ax.set_ylabel("Scoring + filter + evaluation, s")
ax.legend(frameon=False, loc="upper right")
ax.grid(axis="y", color=LIGHT)
ax.set_axisbelow(True)
ax.set_title("10% job on 1, 2, 4 cores: the method matters more than the cores")
save(fig, "fig_cores.png")
