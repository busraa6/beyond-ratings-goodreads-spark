"""Builds the figure and the tables of the final report from the raw measurements in results/*.jsonl.

Every number in the generated files is read from a metric line, so a table changes only when a measurement does.
Usage: python report/make_assets.py     (writes report/generated/)
"""
import json
import statistics as st
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager

HERE = Path(__file__).resolve().parent
RES = HERE.parent / "results"
GEN = HERE / "generated"
GEN.mkdir(exist_ok=True)


def load(name):
    return [json.loads(l) for l in (RES / name).read_text(encoding="utf-8").splitlines() if l.strip()]


CLUSTER, KAGGLE, COLAB = load("metrics.jsonl"), load("metrics_kaggle.jsonl"), load("metrics_colab.jsonl")


def pick(rows, exp, **kw):
    out = [r for r in rows if r["experiment"] == exp and r.get("dataset", "interactions") == "interactions"
           and all(r.get(k) == v for k, v in kw.items())]
    assert out, f"no metric line for {exp} {kw}"
    return out


def mean(rows, key="seconds"):
    return st.mean(r[key] for r in rows)


def num(x):
    return f"{x:,.0f}".replace(",", "{,}")


def table(name, caption, label, cols, head, body, star=False, sep=4):
    env = "table*" if star else "table"
    lines = " \\\\\n".join(" & ".join(r) if isinstance(r, (list, tuple)) else r for r in body)
    lines = lines.replace("\\midrule \\\\", "\\midrule")
    (GEN / f"{name}.tex").write_text(
        f"\\begin{{{env}}}[t]\n\\caption{{{caption}}}\n\\label{{{label}}}\n\\centering\n"
        f"\\setlength{{\\tabcolsep}}{{{sep}pt}}\n\\begin{{tabular}}{{{cols}}}\n\\toprule\n{head} \\\\\n\\midrule\n"
        f"{lines} \\\\\n\\bottomrule\n\\end{{tabular}}\n\\end{{{env}}}\n", encoding="utf-8")


# ---------- Table: ALS training and Spark's own scoring, laptop vs Dataproc ----------
als = dict(rank=32, alpha=10.0, weighted=False)
setups = [("Laptop", "local[*]", 10, 10, 10), ("Dataproc, 2 workers", "dataproc-2w-n2-standard-4", 8, 10, 8),
          ("Dataproc, 4 workers", "dataproc-4w-n2-standard-4", 16, 10, 16),
          ("Dataproc, 7 workers", "dataproc-7w-n2-standard-4", 28, 10, 28), None,
          ("Laptop", "local[*]", 10, 100, 20), ("Dataproc, 7 workers", "dataproc-7w-n2-standard-4", 28, 100, 28)]
body = []
for s in setups:
    if s is None:
        body.append("\\midrule")
        continue
    label, master, cores, pct, blocks = s
    kw = dict(master=master, pct=pct, blocks=blocks, **als)
    keep = lambda rows: [r for r in rows if r.get("shuffle_partitions", 64) == 64 and r.get("storage", "memory") == "memory"]
    tr, sc = keep(pick(CLUSTER, "als_train", **kw)), keep(pick(CLUSTER, "als_exact_scoring", **kw))
    body.append([label, str(cores), f"{pct}\\%", num(mean(tr)), num(mean(sc)),
                 f"{100 * mean(sc) / (mean(tr) + mean(sc)):.0f}\\%"])
table("tab_scaling", "ALS with Spark's built-in top-$K$ scoring (seconds)", "tab:scaling", "lrrrrr",
      "Setup & Cores & Data & Train & Score & Score share", body)

# ---------- Table: scoring methods on the full data ----------
full = dict(pct=100, rank=32, alpha=10.0)
bc = pick(KAGGLE, "fast_scoring", method="broadcast", **full)
po = pick(KAGGLE, "fast_scoring", method="popular", catalog_size=20000, **full)
bo = pick(KAGGLE, "fast_scoring", method="bounded", **full)
lap = pick(CLUSTER, "als_exact_scoring", master="local[*]", pct=100, blocks=20, **als)
dp = pick(CLUSTER, "als_exact_scoring", master="dataproc-7w-n2-standard-4", pct=100, blocks=28, **als)
ov = lambda rows: next(r["overlap@10"] for r in rows if r.get("overlap@10") is not None)
q = lambda r: f"{r['map@10']:.4f}"
table("tab_scoring", "Top-10 lists for all 291{,}641 test users, full data", "tab:scoring", "llrrr",
      "Method & Machine & Time (s) & MAP@10 & Exact",
      [["Spark built-in", "laptop, 10 cores", num(mean(lap)), q(lap[0]), "yes"],
       ["Spark built-in", "Dataproc, 28 vCPU", num(mean(dp)), q(dp[0]), "yes"],
       ["Broadcast", "Kaggle, 4 vCPU", num(mean(bc)), q(bc[0]), "yes"],
       ["Popular 20k", "Kaggle, 4 vCPU", num(mean(po)), q(po[0]), f"{100 * ov(po):.1f}\\%"],
       ["\\textbf{Bounded}", "Kaggle, 4 vCPU", f"\\textbf{{{num(mean(bo))}}}", q(bo[0]), "\\textbf{yes}"]])

# ---------- Table: recommendation quality on the full test set ----------
an = lambda m: pick(KAGGLE, "an_method", pct=100, mode="test", method=m, rank=32)[-1]
mix = pick(KAGGLE, "an_mix", pct=100, mode="test", rank=32)[-1]
sm = lambda m: pick(KAGGLE, "series_method", pct=100, mode="test", method=m)[-1]
smix = pick(KAGGLE, "series_mix", pct=100, mode="test")[-1]
g = pick(KAGGLE, "graph_eval", pct=100, mode="test", catalog_size=30000)[-1]
pop = an("popularity")
rel = lambda r: f"{r['map@10'] / pop['map@10']:.1f}$\\times$"
row = lambda name, r, books, hits: [name, f"{r['recall@10']:.4f}", f"{r['map@10']:.4f}", rel(r),
                                    num(books) if books else "--", hits]
hs = lambda m: f"{100 * sm(m)['series_hit_share']:.0f}\\%"
table("tab_quality", "Full test set (291{,}641 users); series: share of the hits that continue a series on the user's shelf",
      "tab:quality", "lrrrrr", "Method & R@10 & MAP@10 & vs.\\ pop. & Books & Series",
      [row("Popularity", pop, pop["distinct_books@10"], hs("popularity")),
       row("Implicit ALS", an("als"), an("als")["distinct_books@10"], "--"),
       row("ALS + popularity", mix, mix.get("distinct_books@10"), "--"),
       row("\\textbf{Graph RP3$\\beta$}", g, sm("graph")["distinct_books@10"], hs("graph")), "\\midrule",
       row("Series rule", sm("series_rule"), sm("series_rule")["distinct_books@10"], hs("series_rule")),
       row("Graph, no series books", sm("graph_without_series"), sm("graph_without_series")["distinct_books@10"], "0\\%"),
       row("Graph + series rule", smix, smix["distinct_books@10"], "--")], sep=3.5)

# ---------- Table: ALS tuning on the validation period ----------
val = dict(pct=10, val_start="2017-07-01")
grid = {(r["rank"], r["alpha"]): r for r in pick(KAGGLE, "als_tune", **val)}
wt = {(r["w_read"], r["w_rating"], r["w_review"]): r for r in pick(COLAB, "als_tune", rank=32, alpha=10.0, **val)}
pv = pick(KAGGLE, "popularity_tune", **val)[-1]
m3 = lambda r: f"{1000 * r['map@10']:.2f}"
left = [[str(k)] + [m3(grid[(k, a)]) for a in (1.0, 5.0, 10.0, 40.0)] for k in (16, 32, 64)]
right = [["0, 0, 0 (plain)", m3(wt[(0, 0, 0)])], ["1, 1, 1", m3(wt[(1, 1, 1)])], ["1, 3, 3", m3(wt[(1, 3, 3)])],
         ["0, 2, 4", m3(wt[(0, 2, 4)])]]
left.append(["\\multicolumn{5}{l}{Popularity: " + m3(pv) + "}"])
table("tab_tuning", "Validation MAP@10 $\\times 10^3$, 10\\% sample. Left: plain ALS. Right: behavior weights "
      "$w_{\\mathrm{read}}, w_{\\mathrm{rating}}, w_{\\mathrm{review}}$ (rank 32, $\\alpha{=}10$)", "tab:tuning", "rrrrr@{\\hskip 12pt}lr",
      "Rank & $\\alpha{=}1$ & 5 & 10 & 40 & Weights & MAP", [a + b for a, b in zip(left, right)])

# ---------- Figure: scoring time, coverage, graph tuning ----------
for f in ("arial.ttf", "arialbd.ttf"):      # Arial when available (Windows / WSL), else matplotlib's default
    p = Path("/mnt/c/Windows/Fonts") / f
    if p.exists():
        font_manager.fontManager.addfont(str(p))
plt.rcParams.update({"font.family": "sans-serif", "font.sans-serif": ["Arial", "Helvetica", "DejaVu Sans"],
                     "font.size": 7, "axes.labelsize": 7, "xtick.labelsize": 6.5, "ytick.labelsize": 6.5,
                     "axes.spines.top": False, "axes.spines.right": False, "axes.linewidth": 0.6,
                     "xtick.major.width": 0.6, "ytick.major.width": 0.6, "pdf.fonttype": 42})
BLUE, ORANGE, GREEN, GREY, INK = "#2166ac", "#d6604d", "#1b7837", "#7a7a7a", "#222222"
fig = plt.figure(figsize=(7.16, 1.95))
a, b, c = (fig.add_axes(p) for p in ([0.0, 0, 0.25, 1], [0.335, 0, 0.235, 1], [0.745, 0, 0.255, 1]))

pcts = (10, 25, 50, 100)
users = {p: pick(KAGGLE, "fast_als_train", pct=p)[-1]["eval_users_scored"] / 1000 for p in pcts}
curve = lambda m, p, **kw: mean([r for r in pick(KAGGLE, "fast_scoring", method=m, pct=p, rank=32, alpha=10.0, **kw)
                                 if (r.get("tag") == "curve" or p == 100)])
a.plot([users[p] for p in pcts], [curve("broadcast", p) for p in pcts], "o-", color=ORANGE, ms=3, lw=1.2)
a.plot([users[p] for p in pcts], [curve("popular", p, catalog_size=20000) for p in pcts], "s-", color=BLUE, ms=3, lw=1.2)
solo = {p: mean([r for r in pick(KAGGLE, "fast_scoring", method="bounded", pct=p) if r.get("tag") == "solo"]) for p in (10, 100)}
a.plot([users[p] for p in solo], list(solo.values()), "D--", color=GREEN, ms=3, lw=1.2)
a.plot([users[100]], [mean(dp)], "*", color=INK, ms=6, clip_on=False)
a.annotate("Spark, 28 vCPU", (users[100], mean(dp)), xytext=(-5, 2), textcoords="offset points", ha="right", fontsize=6.5)
a.set_xscale("log"), a.set_yscale("log")
a.set_xticks([users[p] for p in pcts], [f"{users[p]:.0f}k" for p in pcts])
a.xaxis.set_minor_locator(matplotlib.ticker.NullLocator())
a.set_ylim(20, 9000), a.set_xlabel("Test users (10, 25, 50, 100% sample)"), a.set_ylabel("Scoring time (s)")
a.text(58, 1350, "broadcast", color=ORANGE, ha="right", fontsize=6.5)
a.text(88, 235, "popular 20k", color=BLUE, ha="right", fontsize=6.5)
a.text(110, 62, "bounded (exact)", color=GREEN, fontsize=6.5)

cov = {r["catalog_size"]: r for r in pick(KAGGLE, "an_coverage", pct=100, mode="test", rank=32)}
ns = sorted(cov)
b.plot(ns, [100 * cov[n]["als_top10_in"] for n in ns], "o-", color=ORANGE, ms=3, lw=1.2)
b.plot(ns, [100 * cov[n]["test_in"] for n in ns], "s-", color=BLUE, ms=3, lw=1.2)
b.axvline(20000, color=GREY, lw=0.6, ls=":")
b.set_xscale("log"), b.set_ylim(0, 105), b.set_xticks([1e3, 1e4, 1e5], ["1k", "10k", "100k"])
b.set_xlabel("Most popular $N$ books"), b.set_ylabel("Inside the $N$ books (%)")
b.text(2600, 74, "ALS top 10", color=ORANGE, fontsize=6.5, ha="left", va="center")
b.text(24000, 34, "books users\nreally add", color=BLUE, fontsize=6.5, va="top")

ge = pick(KAGGLE, "graph_eval", pct=10, mode="validation")
KEYS = ("alpha", "beta", "history", "neighbours", "catalog_size", "decay", "start")
def gv(*v):
    return max(r["map@10"] for r in ge if tuple(r[k] for k in KEYS) == v)
steps = [("pilot setting", gv(.5, .6, 200, 100, 20000, 0.0, "popular")), ("200 neighbors", gv(.5, .6, 200, 200, 20000, 0.0, "popular")),
         ("last 50 books only", gv(.5, .6, 50, 200, 20000, 0.0, "popular")), ("recency decay", gv(.5, .6, 50, 200, 20000, 30.0, "popular")),
         ("start at any book", gv(.5, .6, 50, 200, 20000, 30.0, "all")), ("smaller α, β", gv(.35, .5, 50, 200, 20000, 30.0, "all")),
         ("faster decay", gv(.35, .5, 50, 200, 20000, 15.0, "all")), ("400 neighbors", gv(.35, .5, 50, 400, 20000, 15.0, "all")),
         ("30k catalog", gv(.35, .5, 50, 400, 30000, 15.0, "all"))]
y = list(range(len(steps)))[::-1]
c.barh(y, [1000 * v for _, v in steps], color=[GREY] + [BLUE] * (len(steps) - 1), height=0.66)
for yy, (_, v) in zip(y, steps):
    c.text(1000 * v + 0.25, yy, f"{1000 * v:.1f}", va="center", fontsize=6.5)
c.axvline(1000 * pv["map@10"], color=ORANGE, lw=0.9, ls="--")
c.text(1000 * pv["map@10"], len(steps) - 0.42, "popularity", color=ORANGE, ha="center", va="bottom", fontsize=6.5)
c.set_yticks(y, [("+ " if i else "") + s for i, (s, _) in enumerate(steps)])
c.tick_params(axis="y", length=0), c.set_xlim(0, 24.5), c.set_ylim(-0.5, len(steps) - 0.4)
c.set_xlabel("Validation MAP@10 (×10$^{-3}$)")
for ax, l in ((a, "a"), (b, "b"), (c, "c")):
    ax.text(-0.13 if ax is not c else -0.6, 1.06, l, transform=ax.transAxes, fontweight="bold", fontsize=8, ha="right")
fig.savefig(GEN / "fig_results.pdf", bbox_inches="tight", pad_inches=0.02)
fig.savefig(GEN / "fig_results.png", dpi=220, bbox_inches="tight", pad_inches=0.02)
print({p: (round(curve("broadcast", p)), round(curve("popular", p, catalog_size=20000))) for p in pcts}, solo, steps)
