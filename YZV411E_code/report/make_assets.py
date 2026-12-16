"""Builds the tables, figure and number macros of the progress report from results/metrics.jsonl.
Re-run after new experiments; the .tex picks up report/generated/*.tex automatically.

Usage: python report/make_assets.py
"""
import json
import statistics as st
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker  # noqa: F401  (NullLocator in the curve figure)
import pandas as pd

HERE = Path(__file__).resolve().parent
RES = HERE.parent / "results"
GEN = HERE / "generated"
GEN.mkdir(exist_ok=True)

rows = [json.loads(l) for l in open(RES / "metrics.jsonl")]
for r in rows:
    r.setdefault("master", "local[*]")
    r.setdefault("workers", 0)
    # runs before 28 Nov used the defaults below; E6f varies them on 4 workers
    r.setdefault("shuffle_partitions", 64)
    r.setdefault("storage", "memory")
    # Rows of the failed first fetch attempt were tagged 4w but ran before the fix; ignore them.
FULL = "goodreads_interactions_dedup.json.gz"


def pick(exp, **kw):
    return [r for r in rows if r["experiment"] == exp and all(r.get(k) == v for k, v in kw.items())]


def ms(xs):
    """mean ± std string; a single value is printed as is."""
    if not xs:
        return "--"
    if len(xs) == 1:
        return f"{xs[0]:.0f}" if xs[0] >= 10 else f"{xs[0]:.2f}"
    m, s = st.mean(xs), st.stdev(xs)
    return f"{m:.0f} $\\pm$ {s:.0f}" if m >= 10 else f"{m:.2f} $\\pm$ {s:.2f}"


macros = {}

# ---------- Table I: reading the full data, gzip JSON vs Parquet (local) ----------
rb = defaultdict(list)
ram = defaultdict(list)
for r in pick("read_benchmark", dataset="interactions"):
    rb[(r["format"], r["query"])].append(r["seconds"])
    ram[(r["format"], r["query"])].append(r["peak_ram_gb"])
lines = []
for fmt, label, parts in (("gzip_json", "gzip JSON", "1"), ("parquet", "Parquet", "85")):
    c, a = rb[(fmt, "q_count")], rb[(fmt, "q_agg")]
    lines.append(f"{label} & {parts} & {ms(c)} & {ms(a)} & {max(ram[(fmt, 'q_agg')], default=0):.1f} \\\\")
(GEN / "tab_read.tex").write_text(r"""\begin{table}[t]
\caption{Reading all 228.6M interactions on one laptop. Times in seconds, peak RAM in GB. Parquet: mean $\pm$ std of 5 runs; gzip: 1 run.}
\label{tab:read}
\centering
\begin{tabular}{lrrrr}
\toprule
Format & Tasks & Count & Group-by & RAM \\
\midrule
""" + "\n".join(lines) + r"""
\bottomrule
\end{tabular}
\end{table}
""")
macros.update(ReadCountGz=ms(rb[("gzip_json", "q_count")]), ReadCountPq=ms(rb[("parquet", "q_count")]),
              ReadAggGz=ms(rb[("gzip_json", "q_agg")]), ReadAggPq=ms(rb[("parquet", "q_agg")]),
              ReadRamGz=f"{max(ram[('gzip_json', 'q_agg')]):.1f}", ReadRamPq=f"{max(ram[('parquet', 'q_agg')]):.1f}")
if rb[("parquet", "q_agg")] and rb[("gzip_json", "q_agg")]:
    macros["ReadSpeedup"] = f"{rb[('gzip_json', 'q_agg')][0] / st.mean(rb[('parquet', 'q_agg')]):.0f}"

# ---------- Conversion (E1), local vs cluster ----------
conv = {r["master"]: r for r in pick("convert_gzip_to_parquet", input=FULL)}
summ = [r for r in pick("convert_summary", input=FULL)]
if summ:
    s = summ[0]
    macros.update(Rows=f"{s['rows']:,}", InGB=f"{s['input_gb']:.2f}", PqGB=f"{s['parquet_gb']:.2f}")
loc = conv.get("local[*]")
if loc:
    macros.update(ConvLocalMin=f"{loc['seconds'] / 60:.1f}", ConvLocalRAM=f"{loc['peak_ram_gb']:.1f}")
c4 = conv.get("dataproc-masteronly-n2-standard-4")  # one 4-vCPU VM (the conversion is single-task anyway)
macros["ConvClusterMin"] = f"{c4['seconds'] / 60:.1f}" if c4 else "--"
f = pick("fetch_raw", file=FULL)
if f:
    macros.update(FetchMin=f"{f[-1]['seconds'] / 60:.0f}", FetchConn=str(f[-1].get("connections", 1)))

# ---------- Split + Table II: recommendation quality (10% sample, local) ----------
sp = pick("build_split", dataset="interactions", pct=10, master="local[*]")
if sp:
    s = sp[-1]
    macros.update(TrainRows=f"{s['train_rows'] / 1e6:.1f}M", TestRows=f"{s['test_rows'] / 1e3:.0f}K",
                  EvalUsers=f"{s['eval_users']:,}", ColdUsers=f"{s['cold_start_users']:,}")
pop = pick("popularity_baseline", dataset="interactions", pct=10, master="local[*]")
model_lines = []
if pop:
    p = pop[-1]
    model_lines.append(f"Popularity & -- & {p['seconds']:.0f} & {p['peak_ram_gb']:.1f} & {p['recall@10']:.4f} & {p['map@10']:.4f} \\\\")
for w, label, rank, alpha in ((False, "Implicit ALS", 32, 10.0), (True, "Weighted ALS", 32, 10.0),
                              (False, "Tuned ALS$^{\\dagger}$", 128, 5.0)):
    kw = dict(dataset="interactions", pct=10, master="local[*]", weighted=w, blocks=10, rank=rank, alpha=alpha)
    tr, sc = pick("als_train", **kw), pick("als_exact_scoring", **kw)
    if tr and sc:
        # times: mean over repeated runs (same numbers as Table III); quality is identical across runs (seed 42)
        t_m, s_m = st.mean(r["seconds"] for r in tr), st.mean(r["seconds"] for r in sc)
        ram = max(max(r["peak_ram_gb"] for r in tr), max(r["peak_ram_gb"] for r in sc))
        q = sc[-1]
        model_lines.append(f"{label} & {t_m:.0f} & {s_m:.0f} & {ram:.1f} & {q['recall@10']:.4f} & {q['map@10']:.4f} \\\\")
        if label == "Implicit ALS":
            macros.update(AlsTrain=f"{t_m:.0f}", AlsScore=f"{s_m:.0f}", ScoreRatio=f"{s_m / t_m:.0f}")
(GEN / "tab_models.tex").write_text(r"""\begin{table}[t]
\caption{Test results, 10\% sample, laptop. Seconds; RAM: peak RSS (GB). ALS: rank 32, $\alpha{=}10$; $^{\dagger}$rank 128, $\alpha{=}5$ (best validation MAP@10).}
\label{tab:models}
\centering
\begin{tabular}{lrrrrr}
\toprule
Model & Train & Score & RAM & R@10 & MAP@10 \\
\midrule
""" + "\n".join(model_lines) + r"""
\bottomrule
\end{tabular}
\end{table}
""")

# ---------- Table III: laptop vs Dataproc (ALS rank 32, 10 iterations) ----------
# (master, label, sample %, ALS blocks)
L, VM = "local[*]", "dataproc-masteronly-n2-standard-4"
D2, D4, D7 = (f"dataproc-{w}w-n2-standard-4" for w in (2, 4, 7))
# The accidental master-only runs (local Spark on a cluster's master node) are not reported.
setups = [  # rows without any result yet are left out of the table
    (L, "Laptop", 10, 10),
    (D2, "Dataproc 2w", 10, 8), (D4, "Dataproc 4w", 10, 16), (D7, "Dataproc 7w", 10, 28),
    (L, "Laptop", 25, 10), (D7, "Dataproc 7w", 25, 28),
    (L, "Laptop", 100, 10), (L, "Laptop$^{*}$", 100, 20), (D7, "Dataproc 7w", 100, 28),
]
scale_lines = []
for master, label, pct, blocks in setups:
    dflt = dict(dataset="interactions", pct=pct, master=master, weighted=False, blocks=blocks, rank=32,
                shuffle_partitions=64, storage="memory")
    tr_rows, sc_rows = pick("als_train", **dflt), pick("als_exact_scoring", **dflt)
    tr = [r["seconds"] for r in tr_rows]
    sc = [r["seconds"] for r in sc_rows]
    failed = pick("als_train_failed", dataset="interactions", pct=pct, master=master)
    if not tr and not sc:
        if failed:  # e.g. the laptop running out of Java heap on the full data
            mem = "/".join(sorted({f.get("driver_mem", "?") for f in failed}))
            scale_lines.append(f"{label} & {pct}\\% & {blocks} & OOM & -- & -- \\\\")
            macros["LapFOOM"] = mem
        continue
    # Memory: peak RSS on the laptop; busiest executor heap on Dataproc (only recorded from 28 Nov on).
    if master == L:
        mem_s = f"{max(r['peak_ram_gb'] for r in tr_rows + sc_rows):.1f}"
    else:
        heap = [r["exec_peak_heap_gb_max"] for r in tr_rows + sc_rows if r.get("exec_peak_heap_gb_max")]
        mem_s = f"{max(heap):.1f}$^{{h}}$" if heap else "--"
    scale_lines.append(f"{label} & {pct}\\% & {blocks} & {ms(tr)} & {ms(sc)} & {mem_s} \\\\")
    key = {(L, 10, 10): "Lap", (L, 25, 10): "LapQ", (L, 100, 20): "LapFB", (VM, 10, 10): "VM",
           (D2, 10, 8): "Two", (D4, 10, 16): "Four", (D7, 10, 28): "Seven",
           (D7, 25, 28): "SevenQ", (D7, 100, 28): "SevenF"}.get((master, pct, blocks))
    if key:
        macros[key + "Train"] = f"{st.mean(tr):.0f}" if tr else "--"
        macros[key + "Score"] = f"{st.mean(sc):.0f}" if sc else "--"
(GEN / "tab_scaling.tex").write_text(r"""\begin{table}[t]
\caption{ALS (rank 32) on the laptop and on Dataproc (\texttt{n2-standard-4} workers). Seconds, mean $\pm$ std where repeated. Mem (GB): laptop peak RSS; $^{h}$busiest executor heap. Laptop heap 14\,GiB, OOM: out of memory; $^{*}$18\,GiB.}
\label{tab:scaling}
\centering
\setlength{\tabcolsep}{4pt}
\begin{tabular}{lrrrrr}
\toprule
Setup & Sample & Blocks & Train & Scoring & Mem \\
\midrule
""" + "\n".join(scale_lines) + r"""
\bottomrule
\end{tabular}
\end{table}
""")

# ---------- Table IV: Spark settings on 16 worker vCPUs (10% sample, ALS rank 32) ----------
D8 = "dataproc-2w-n2-standard-8"
settings = [  # (label, master, blocks, shuffle partitions, storage)
    ("4w, default", D4, 16, 64, "memory"),
    ("shuffle 32", D4, 16, 32, "memory"),
    ("shuffle 128", D4, 16, 128, "memory"),
    ("disk-only storage", D4, 16, 64, "disk"),
    ("ALS blocks 8", D4, 8, 64, "memory"),
    ("ALS blocks 32", D4, 32, 64, "memory"),
    ("2w n2-standard-8", D8, 16, 64, "memory"),
]
set_lines = []
for label, master, blocks, sp, sto in settings:
    kw = dict(dataset="interactions", pct=10, master=master, weighted=False, rank=32, blocks=blocks,
              shuffle_partitions=sp, storage=sto)
    tr, sc = pick("als_train", **kw), pick("als_exact_scoring", **kw)
    if not tr and not sc:
        continue
    heap = [r["exec_peak_heap_gb_max"] for r in tr + sc if r.get("exec_peak_heap_gb_max")]
    set_lines.append(f"{label} & {ms([r['seconds'] for r in tr])} & {ms([r['seconds'] for r in sc])} & "
                     f"{(f'{max(heap):.1f}' if heap else '--')} \\\\")
    key = {"4w, default": "SetBase", "shuffle 32": "SetSpLow", "shuffle 128": "SetSpHigh",
           "disk-only storage": "SetDisk", "ALS blocks 8": "SetBEight", "ALS blocks 32": "SetBThirtyTwo",
           "2w n2-standard-8": "SetBig"}[label]
    macros[key + "Train"] = f"{st.mean(r['seconds'] for r in tr):.0f}" if tr else "--"
    macros[key + "Score"] = f"{st.mean(r['seconds'] for r in sc):.0f}" if sc else "--"
    macros[key + "Heap"] = f"{max(heap):.1f}" if heap else "--"
(GEN / "tab_settings.tex").write_text(r"""\begin{table}[t]
\caption{One change at a time from the default (4 workers, 16 blocks, 64 shuffle partitions, cached), 10\% sample. Seconds, 2 runs; Heap: busiest executor peak (GB).}
\label{tab:settings}
\centering
\begin{tabular}{lrrr}
\toprule
Setting & Train & Scoring & Heap \\
\midrule
""" + "\n".join(set_lines) + r"""
\bottomrule
\end{tabular}
\end{table}
""")

# ---------- Tuning on the validation period (10% sample, 2017-07-01 .. 2017-09-01) ----------
tune = [r for r in pick("als_tune", dataset="interactions", pct=10) if r.get("rank") == 32 and r.get("reg") == 0.1]
if tune:
    best = max(tune, key=lambda r: r["map@10"])
    worst = min(tune, key=lambda r: r["map@10"])
    macros.update(TuneAlphas=", ".join(f"{r['alpha']:g}" for r in sorted(tune, key=lambda r: r["alpha"])),
                  TuneBestAlpha=f"{best['alpha']:g}", TuneBestR=f"{best['recall@10']:.4f}", TuneBestMAP=f"{best['map@10']:.4f}",
                  TuneAlphaWorstMAP=f"{worst['map@10']:.4f}")
r64 = pick("als_tune", dataset="interactions", pct=10, rank=64)
if r64:
    macros["TuneSixtyFourMAP"] = f"{r64[-1]['map@10']:.4f}"
tp = pick("popularity_tune", dataset="interactions", pct=10)
if tp:
    macros.update(TunePopR=f"{tp[-1]['recall@10']:.4f}", TunePopMAP=f"{tp[-1]['map@10']:.4f}")
other = [r for r in pick("als_tune", dataset="interactions", pct=10) if not (r.get("rank") == 32 and r.get("reg") == 0.1)]
if other:
    best_o = max(other, key=lambda r: r["map@10"])
    macros.update(TuneOtherN=str(len(other)), TuneOtherBestMAP=f"{best_o['map@10']:.4f}",
                  TuneOtherBest=f"rank {best_o['rank']}, reg {best_o['reg']:g}")

alltune = pick("als_tune", dataset="interactions", pct=10)
if alltune:
    b = max(alltune, key=lambda r: r["map@10"])
    macros.update(TuneN=str(len(alltune)), TuneTopRank=str(b["rank"]), TuneTopAlpha=f"{b['alpha']:g}",
                  TuneTopR=f"{b['recall@10']:.4f}", TuneTopMAP=f"{b['map@10']:.4f}")
tk = dict(dataset="interactions", pct=10, master="local[*]", rank=128, alpha=5.0, weighted=False)
ttr, tsc = pick("als_train", **tk), pick("als_exact_scoring", **tk)
if ttr and tsc:
    macros.update(TunedTrain=f"{ttr[-1]['seconds']:.0f}", TunedR=f"{tsc[-1]['recall@10']:.4f}",
                  TunedMAP=f"{tsc[-1]['map@10']:.4f}")
    if pop:  # absolute test-set gain of tuned ALS over popularity (10% sample)
        macros.update(TunedGainR=f"{tsc[-1]['recall@10'] - pop[-1]['recall@10']:.4f}",
                      TunedGainMAP=f"{tsc[-1]['map@10'] - pop[-1]['map@10']:.4f}")

# ---------- Shortlist check (07_shortlist_check.py) ----------
sl = {r["model"]: r for r in pick("shortlist_check", dataset="interactions", pct=10, candidates=200)}
if "implicit_als" in sl and "popularity" in sl:
    a, p_ = sl["implicit_als"], sl["popularity"]
    no_pop = "none" if p_["users_below_10"] == 0 else f"{p_['users_below_10']:,}"
    macros["ShortlistNote"] = (f"Only {a['users_below_10']:,} of {a['eval_users']:,} test users "
                               f"({100 * a['share_below_10']:.2f}\\%) got fewer than 10 ALS recommendations "
                               f"({no_pop} with popularity).")
else:
    macros["ShortlistNote"] = ""

# ---------- Full data on the laptop ----------
full_tr = pick("als_train", dataset="interactions", pct=100, master="local[*]")
full_sc = pick("als_exact_scoring", dataset="interactions", pct=100, master="local[*]")
full_pop = pick("popularity_baseline", dataset="interactions", pct=100, master="local[*]")
if full_sc:
    f = full_sc[-1]
    sev = pick("als_exact_scoring", dataset="interactions", pct=100, master=D7, blocks=28, rank=32)
    if sev:
        macros["FullScoreSpeedup"] = f"{f['seconds'] / st.mean(r['seconds'] for r in sev):.2f}"
    macros.update(FullScoreH=f"{f['seconds'] / 3600:.1f}", FullScoreRAM=f"{f['peak_ram_gb']:.1f}",
                  FullR=f"{f['recall@10']:.4f}", FullMAP=f"{f['map@10']:.4f}", FullUsers=f"{f['eval_users']:,}")
if full_pop:
    macros.update(FullPopR=f"{full_pop[-1]['recall@10']:.4f}", FullPopMAP=f"{full_pop[-1]['map@10']:.4f}")
# 25% sample on the laptop (untuned ALS, 10 blocks) vs popularity
q_sc = pick("als_exact_scoring", dataset="interactions", pct=25, master="local[*]", rank=32, blocks=10)
q_pop = pick("popularity_baseline", dataset="interactions", pct=25, master="local[*]")
if q_sc and q_pop:
    macros.update(QuarterR=f"{q_sc[-1]['recall@10']:.4f}", QuarterMAP=f"{q_sc[-1]['map@10']:.4f}",
                  QuarterPopR=f"{q_pop[-1]['recall@10']:.4f}", QuarterPopMAP=f"{q_pop[-1]['map@10']:.4f}")

# ---------- Kaggle runs (results/metrics_kaggle.jsonl): one 4-vCPU machine, ~30 GB RAM ----------
kag_path = RES / "metrics_kaggle.jsonl"
kag = [json.loads(l) for l in open(kag_path)] if kag_path.exists() else []


# graph setting of a graph_eval / graph_best line; round 1 (notebook beyond-ratings-graph) is the setting used in the
# paired analysis (11_analysis.py --graph-from-validation), round 2 the later wider search
gset = lambda r: tuple(r.get(k) for k in ("alpha", "beta", "history", "neighbours", "catalog_size", "decay", "start"))
GRAPH_R1 = (0.5, 0.6, 50, 200, 20000, 30.0, "all")
ROUND2_START = "2026-12-16T08"   # notebook beyond-ratings-graph2 (times in UTC); round 1 ran on Dec 15


def kpick(exp, **kw):
    return [r for r in kag if r["experiment"] == exp and all(r.get(k) == v for k, v in kw.items())]


# Table V: top-K scoring methods (10_fast_scoring.py). "Cand." = candidate generation only; "Total" adds the
# shelf filter and evaluation, which is what als_exact_scoring measured on the laptop and on Dataproc.
# 10% rows: the first runs (32 shuffle partitions, untagged). 100% rows: every full-data run (first run, the two
# repeats and the solo run), shown as the mean; Kaggle sessions differed up to 1.9x in speed, see RESULTS_KAGGLE.md.
FULL_TAGS = (None, "repeats", "solo")


def full_runs(exp, **kw):
    return [r for r in kpick(exp, dataset="interactions", pct=100, rank=32, alpha=10.0, **kw)
            if r.get("tag") in FULL_TAGS]


fast_lines = []


def fast_row(label, pct, cores, runs, cand, total, r):
    c = f"{cand:.0f}" if cand is not None else "--"
    return (f"{label} & {pct}\\% & {cores} & {runs} & {c} & {total:.0f} & {r['recall@10']:.4f} & "
            f"{r['map@10']:.4f} \\\\")


METHODS = (("spark", None, "Spark"), ("broadcast", None, "Broadcast"), ("popular", 20000, "Popular 20k"),
           ("popular", 50000, "Popular 50k"), ("bounded", 20000, "Bounded 20k (exact)"))
for method, n, label in METHODS:
    kw = dict(dataset="interactions", pct=10, rank=32, alpha=10.0, method=method)
    if n:
        kw["catalog_size"] = n
    fs = [r for r in kpick("fast_scoring", **kw) if r.get("tag") in (None, "solo")]
    if fs:
        f = fs[-1]
        fast_lines.append(fast_row(f"{label}, Kaggle", 10, "4", 1, f["score_seconds"], f["seconds"], f))
lap = pick("als_exact_scoring", dataset="interactions", pct=100, master=L, blocks=20, rank=32)
sev = pick("als_exact_scoring", dataset="interactions", pct=100, master=D7, blocks=28, rank=32)
fast_lines.append("\\midrule")
if lap:
    fast_lines.append(fast_row("Spark, laptop", 100, "10", len(lap), None, lap[-1]["seconds"], lap[-1]))
if sev:
    fast_lines.append(fast_row("Spark, Dataproc 7w", 100, "28", len(sev), None,
                               st.mean(r["seconds"] for r in sev), sev[-1]))
full = {}
for method, n, label in METHODS[1:]:
    fs = full_runs("fast_scoring", method=method, **({"catalog_size": n} if n else {}))
    if fs:
        full[(method, n)] = fs
        fast_lines.append(fast_row(f"{label}, Kaggle", 100, "4", len(fs), st.mean(r["score_seconds"] for r in fs),
                                   st.mean(r["seconds"] for r in fs), fs[-1]))
(GEN / "tab_fast_scoring.tex").write_text(r"""\begin{table}[t]
\caption{Top-$K$ scoring for ALS (rank 32, $\alpha{=}10$, seed 42). Seconds, mean over the runs. Cand.: candidate generation only; Total: incl.\ shelf filter and evaluation. Popular $N$: exact scores over the $N$ books added most in the 62 days before the cutoff. Bounded: popular books for everyone, rare books only where $\lVert u\rVert\lVert v\rVert$ can still beat the user's 10th unseen score (exact). Kaggle sessions differed up to 1.9$\times$ in speed; ratios within one session are stable.}
\label{tab:fast}
\centering
\setlength{\tabcolsep}{2.5pt}
\begin{tabular}{lrrrrrrr}
\toprule
Method & Data & Cores & Runs & Cand. & Total & R@10 & MAP@10 \\
\midrule
""" + "\n".join(fast_lines) + r"""
\bottomrule
\end{tabular}
\end{table}
""")

ftr = full_runs("fast_als_train")
fb, fp = full.get(("broadcast", None)), full.get(("popular", 20000))
if ftr and fb and fp:
    mtr, mb, mp = (st.mean(r["seconds"] for r in x) for x in (ftr, fb, fp))
    macros.update(KagFullRuns=str(len(fp)), KagFullTrain=f"{mtr:.0f}", KagFullTrainMin=f"{mtr / 60:.0f}",
                  KagFullBooks=f"{ftr[-1]['books']:,}", KagFullUsers=f"{ftr[-1]['eval_users_scored']:,}",
                  KagFullBcastCand=f"{st.mean(r['score_seconds'] for r in fb):.0f}", KagFullBcastTotal=f"{mb:.0f}",
                  KagFullPopCand=f"{st.mean(r['score_seconds'] for r in fp):.0f}", KagFullPopTotal=f"{mp:.0f}",
                  KagFullPopTotalMin=f"{min(r['seconds'] for r in fp):.0f}",
                  KagFullPopTotalMax=f"{max(r['seconds'] for r in fp):.0f}",
                  KagFullPopR=f"{fp[-1]['recall@10']:.4f}", KagFullPopMAP=f"{fp[-1]['map@10']:.4f}",
                  KagFullBookShare=f"{100 * 20000 / ftr[-1]['books']:.2f}",
                  KagFullEndToEndMin=f"{(mtr + mp) / 60:.0f}")
    # popular vs broadcast inside the same session (same run index): the stable speed-up
    same = [b["seconds"] / p["seconds"] for b in fb for p in fp
            if b.get("repeat", 0) == p.get("repeat", 0) and b.get("tag") == p.get("tag")]
    if same:
        macros.update(PopVsBcastMin=f"{min(same):.1f}", PopVsBcastMax=f"{max(same):.1f}")
    if sev:
        s7 = st.mean(r["seconds"] for r in sev)
        tr7 = pick("als_train", dataset="interactions", pct=100, master=D7, blocks=28, rank=32)
        macros.update(KagPopVsSeven=f"{s7 / mp:.0f}", KagBcastVsSeven=f"{s7 / mb:.1f}",
                      KagPopVsSevenMin=f"{s7 / max(r['seconds'] for r in fp):.0f}",
                      KagPopVsSevenMax=f"{s7 / min(r['seconds'] for r in fp):.0f}")
        if tr7:
            macros["SevenEndToEndMin"] = f"{(st.mean(r['seconds'] for r in tr7) + s7) / 60:.0f}"
fbd = full.get(("bounded", 20000))
if fbd:
    b = fbd[-1]
    macros.update(BoundFullTotal=f"{b['seconds']:.0f}", BoundFullUserShare=f"{100 * b['fallback_user_share']:.0f}",
                  BoundFullRarePerUser=f"{b['fallback_rare_per_user']:,.0f}", BoundFullOverlap=f"{b['overlap@10']}")
    # same session (tag/repeat) as the bounded run: the stable speed-ups
    same_b = [r for r in (fb or []) if r.get("tag") == b.get("tag") and r.get("repeat") == b.get("repeat")]
    same_p = [r for r in (fp or []) if r.get("tag") == b.get("tag") and r.get("repeat") == b.get("repeat")]
    if same_b:
        macros["BoundVsBcast"] = f"{same_b[0]['seconds'] / b['seconds']:.0f}"
    if same_p:
        macros["BoundVsPop"] = f"{same_p[0]['seconds'] / b['seconds']:.1f}"
    if sev:
        macros["BoundVsSeven"] = f"{st.mean(r['seconds'] for r in sev) / b['seconds']:.0f}"
    macros["BoundRareShare"] = f"{100 * b['fallback_rare_per_user'] / b['rare_books']:.2f}"
for rank, alpha, key in ((32, 10.0, "TenThirtyTwo"), (64, 1.0, "TenSixtyFour")):
    by = {r["method"] + str(r.get("catalog_size") or ""): r
          for r in kpick("fast_scoring", dataset="interactions", pct=10, rank=rank, alpha=alpha) if "tag" not in r}
    if "spark" in by and "broadcast" in by and "popular20000" in by:
        sp_, bc_, po_ = by["spark"]["score_seconds"], by["broadcast"]["score_seconds"], by["popular20000"]["score_seconds"]
        macros.update(**{f"Kag{key}Spark": f"{sp_:.0f}", f"Kag{key}Bcast": f"{bc_:.0f}", f"Kag{key}Pop": f"{po_:.0f}",
                         f"Kag{key}BcastX": f"{sp_ / bc_:.1f}", f"Kag{key}PopX": f"{sp_ / po_:.0f}"})

# Core scaling (tag "cores"): the same 10% job with local[1], local[2], local[4] in one session
cores = defaultdict(dict)
for r in kpick("fast_als_train", pct=10, tag="cores") + kpick("fast_scoring", pct=10, tag="cores"):
    n = int(r["master"].strip("local[]"))
    cores[n][r.get("method", "train")] = r
if len(cores) >= 2 and all(len(d) == 4 for d in cores.values()):
    cell = lambda r: f"{r['score_seconds']:.0f} / {r['seconds']:.0f}"
    co_lines = [f"{n} & {d['train']['seconds']:.0f} & {cell(d['broadcast'])} & {cell(d['popular'])} & "
                f"{cell(d['bounded'])} & {d['bounded']['peak_ram_gb']:.1f} \\\\" for n, d in sorted(cores.items())]
    (GEN / "tab_cores.tex").write_text(r"""\begin{table}[t]
\caption{Core scaling: the same 10\% job (rank 32, $\alpha{=}10$) with 1, 2 and 4 Spark cores in one Kaggle session. Seconds, scoring / total; RAM: peak of the bounded run in GB. Recall and MAP are identical on every core count. Kaggle's 4 vCPUs are most likely 2 physical cores with hyper-threading.}
\label{tab:cores}
\centering
\setlength{\tabcolsep}{3pt}
\begin{tabular}{rrrrrr}
\toprule
Cores & Train & Broadcast & Popular 20k & Bounded & RAM \\
\midrule
""" + "\n".join(co_lines) + r"""
\bottomrule
\end{tabular}
\end{table}
""")
    lo, hi = sorted(cores)[0], sorted(cores)[1]
    gains = [cores[lo][m]["seconds"] / cores[hi][m]["seconds"] for m in ("train", "broadcast", "popular", "bounded")]
    macros.update(CoresOneTwoMin=f"{min(gains):.1f}", CoresOneTwoMax=f"{max(gains):.1f}")

# Series check (15_series.py, notebook beyond-ratings-series): full test set
sm = {r["method"]: r for r in kpick("series_method", pct=100, mode="test")}
smix = kpick("series_mix", pct=100, mode="test")
stg = kpick("series_targets", pct=100, mode="test")
ssig = {(r["a"], r["b"], r["metric"]): r for r in kpick("series_significance", pct=100, mode="test")}
if all(k in sm for k in ("popularity", "series_rule", "graph_without_series", "graph")) and smix and stg:
    mxs = smix[-1]
    share = lambda r, k: f"{100 * r[k]:.1f}\\%" if k in r else "--"
    s_rows = [("Popularity", sm["popularity"]), ("Series rule", sm["series_rule"]),
              ("Graph without series books", sm["graph_without_series"]), ("Graph (RP3$\\beta$)", sm["graph"]),
              (f"Graph + series rule ($\\lambda{{=}}{mxs['lambda']:g}$)", mxs)]
    best = max(r["map@10"] for _, r in s_rows)
    bf = lambda r, k: f"\\textbf{{{r[k]:.4f}}}" if r["map@10"] == best else f"{r[k]:.4f}"
    s_lines = [f"{lab} & {bf(r, 'recall@10')} & {bf(r, 'map@10')} & {share(r, 'series_rec_share')} & "
               f"{share(r, 'series_hit_share')} \\\\" for lab, r in s_rows]
    (GEN / "tab_series.tex").write_text(r"""\begin{table}[t]
\caption{How much of the graph is ``the next book of a series''? Full test set. Series: books grouped by (series title, first author); a series book is an unread work of a series the user had started. Series rule: unread works of the series in the user's last 50 books, filled with popularity. Last columns: share of series books among the recommendations and among the hits.}
\label{tab:series}
\centering
\setlength{\tabcolsep}{3pt}
\begin{tabular}{lrrrr}
\toprule
Method & R@10 & MAP@10 & Recs & Hits \\
\midrule
""" + "\n".join(s_lines) + r"""
\bottomrule
\end{tabular}
\end{table}
""")
    g, gw, sr, po = sm["graph"], sm["graph_without_series"], sm["series_rule"], sm["popularity"]
    pc = lambda a, b: f"{100 * (a / b - 1):.0f}"
    macros.update(SeriesTargetShare=f"{100 * stg[-1]['series_target_share']:.0f}",
                  SeriesUserShare=f"{100 * stg[-1]['users_with_series_target_share']:.0f}",
                  SeriesRuleR=f"{sr['recall@10']:.4f}", SeriesRuleMAP=f"{sr['map@10']:.4f}",
                  SeriesRuleVsPopR=pc(sr["recall@10"], po["recall@10"]), SeriesRuleVsPopMAP=pc(sr["map@10"], po["map@10"]),
                  GraphNoSeriesR=f"{gw['recall@10']:.4f}", GraphNoSeriesMAP=f"{gw['map@10']:.4f}",
                  GraphNoSeriesVsPopR=pc(gw["recall@10"], po["recall@10"]),
                  GraphNoSeriesVsPopMAP=pc(gw["map@10"], po["map@10"]),
                  GraphNoSeriesHitsKept=f"{100 * gw['hits'] / g['hits']:.0f}",
                  GraphSeriesHitShare=f"{100 * g['series_hit_share']:.0f}",
                  GraphVsRuleR=pc(g["recall@10"], sr["recall@10"]), GraphVsRuleMAP=pc(g["map@10"], sr["map@10"]),
                  GraphSeriesLambda=f"{mxs['lambda']:g}", GraphSeriesR=f"{mxs['recall@10']:.4f}",
                  GraphSeriesMAP=f"{mxs['map@10']:.4f}",
                  GraphSeriesGainR=f"{ssig[('graph+series', 'graph', 'recall@10')]['rel_diff_pct']:.1f}",
                  GraphSeriesGainMAP=f"{ssig[('graph+series', 'graph', 'map@10')]['rel_diff_pct']:.1f}")

# Table VIII + Figure 2: data-size curve (tag "curve": 3 runs per size in one session; 100% = the full-data runs)
curve = defaultdict(lambda: defaultdict(list))
for r in kag:
    if r.get("rank") != 32 or r.get("alpha") != 10.0 or r.get("dataset") != "interactions":
        continue
    if not (r.get("tag") == "curve" or (r.get("pct") == 100 and r.get("tag") in FULL_TAGS)):
        continue
    if r["experiment"] == "fast_als_train":
        curve[r["pct"]]["train"].append(r)
    elif r["experiment"] == "fast_scoring" and r["method"] in ("broadcast", "popular", "bounded") \
            and r.get("catalog_size") in (None, 20000):
        curve[r["pct"]][r["method"]].append(r)
if len(curve) >= 2:
    c_lines = []
    for pct in sorted(curve):
        d = curve[pct]
        users = (d["broadcast"] or d["popular"])[-1]["eval_users"]
        cell = lambda m: (f"{st.mean(r['score_seconds'] for r in d[m]):.0f} / {st.mean(r['seconds'] for r in d[m]):.0f}"
                          if d[m] else "--")
        c_lines.append(f"{pct}\\% & {users:,} & {len(d['popular'])} & {st.mean(r['seconds'] for r in d['train']):.0f} & "
                       f"{cell('broadcast')} & {cell('popular')} \\\\".replace(",", "{,}"))
    (GEN / "tab_curve.tex").write_text(r"""\begin{table}[t]
\caption{Data-size curve on one 4-vCPU Kaggle machine (rank 32, $\alpha{=}10$). Seconds, mean over the runs; candidates / total. Popular-candidate scoring grows linearly with the users, exact broadcast scoring with users $\times$ books. Recall and MAP are equal for both methods at every size.}
\label{tab:curve}
\centering
\setlength{\tabcolsep}{3pt}
\begin{tabular}{rrrrrr}
\toprule
Sample & Users & Runs & Train & Broadcast & Popular 20k \\
\midrule
""" + "\n".join(c_lines) + r"""
\bottomrule
\end{tabular}
\end{table}
""")
    import sys as _sys
    _sys.path.insert(0, str(HERE.parent / "src"))
    import eda_figures as ef  # noqa: E402
    ef.style(7)
    fig, ax = plt.subplots(figsize=(3.4, 2.0))
    xs = sorted(curve)
    for key, label, color in (("train", "ALS training", ef.GREY), ("broadcast", "Broadcast scoring (exact)", ef.ORANGE),
                              ("popular", "Popular-20k scoring", ef.BLUE)):
        ys = [st.mean(r["seconds"] for r in curve[p][key]) if curve[p][key] else None for p in xs]
        ax.plot(xs, ys, "-o", color=color, ms=3, lw=1.4, label=label)
    if sev:
        ax.plot([100], [st.mean(r["seconds"] for r in sev)], "s", color=ef.INK, ms=4,
                label="Spark scoring, 28-core cluster")
    ax.set_xscale("log"); ax.set_yscale("log")
    ax.set_xticks(xs); ax.set_xticklabels([f"{p}%" for p in xs])
    ax.xaxis.set_minor_locator(matplotlib.ticker.NullLocator())
    ax.set_xlabel("Sample of users"); ax.set_ylabel("Seconds (total)")
    ax.legend(fontsize=6, loc="upper left")
    ef._save(fig, GEN / "fig_curve.pdf")
    p10, p50 = curve.get(10), curve.get(50)
    if p10 and p50:
        g = lambda d, m: st.mean(r["seconds"] for r in d[m])
        macros.update(CurvePopGrowth=f"{g(p50, 'popular') / g(p10, 'popular'):.1f}",
                      CurveBcastGrowth=f"{g(p50, 'broadcast') / g(p10, 'broadcast'):.1f}",
                      CurveTrainGrowth=f"{g(p50, 'train') / g(p10, 'train'):.1f}")

# Table IX: ALS vs popularity vs the mix (11_analysis.py), test sets, with paired tests against popularity
an = [r for r in kag if r["experiment"].startswith("an_") and r.get("rank") == 32 and r.get("alpha") == 10.0]
if an:
    def an_pick(exp, **kw):
        return [r for r in an if r["experiment"] == exp and all(r.get(k) == v for k, v in kw.items())]
    m_lines = []
    for pct in (100, 10):
        meth = {r["method"]: r for r in an_pick("an_method", mode="test", pct=pct)}
        mix = an_pick("an_mix", mode="test", pct=pct)
        if not meth or not mix:
            continue
        mx = mix[-1]
        sig = {(r["a"], r["b"], r["metric"]): r for r in an_pick("an_significance", mode="test", pct=pct)}
        def vs_pop(a, metric):
            s = sig.get((a, "popularity", metric))
            return f"{s['rel_diff_pct']:+.0f}\\%" if s else "--"
        if m_lines:
            m_lines.append("\\midrule")
        lab = "Full" if pct == 100 else f"{pct}\\%"
        m_lines += [f"{lab} & ALS & {meth['als']['recall@10']:.4f} & {meth['als']['map@10']:.4f} & "
                    f"{vs_pop('als', 'recall@10')} & {vs_pop('als', 'map@10')} \\\\",
                    f" & Popularity & {meth['popularity']['recall@10']:.4f} & {meth['popularity']['map@10']:.4f} & -- & -- \\\\",
                    f" & Mix ($\\lambda{{=}}{mx['lambda']:g}$) & \\textbf{{{mx['recall@10']:.4f}}} & "
                    f"\\textbf{{{mx['map@10']:.4f}}} & {vs_pop('mix', 'recall@10')} & {vs_pop('mix', 'map@10')} \\\\"]
        # RP3beta graph (graph.py): full data from 11_analysis.py (paired tests), 10% from 14_graph.py (test line)
        gm = meth.get("graph")
        if gm is None:
            g10 = [r for r in kag if r["experiment"] == "graph_eval" and r.get("mode") == "test" and r.get("pct") == pct
                   and r.get("dataset") == "interactions" and gset(r) == GRAPH_R1]
            gm = g10[-1] if g10 else None
        if gm:
            pop = meth["popularity"]
            rel = lambda metric: (vs_pop("graph", metric) if ("graph", "popularity", metric) in sig
                                  else f"{100 * (gm[metric] / pop[metric] - 1):+.0f}\\%")
            m_lines.append(f" & Graph (RP3$\\beta$) & \\textbf{{{gm['recall@10']:.4f}}} & \\textbf{{{gm['map@10']:.4f}}} & "
                           f"{rel('recall@10')} & {rel('map@10')} \\\\")
            m_lines[-2] = m_lines[-2].replace("\\textbf{", "{")       # the graph is the best, not the mix
        if pct == 100:
            s_r, s_m = sig[("als", "popularity", "recall@10")], sig[("als", "popularity", "map@10")]
            x_r, x_m = sig[("mix", "popularity", "recall@10")], sig[("mix", "popularity", "map@10")]
            y_r, y_m = sig[("mix", "als", "recall@10")], sig[("mix", "als", "map@10")]
            ties = 100 * s_r["ties"] / s_r["n"]
            macros.update(SigAlsPopR=f"{s_r['rel_diff_pct']:.1f}", SigAlsPopRp=f"{s_r['p_value']:.0e}",
                          SigAlsPopMAP=f"{s_m['rel_diff_pct']:+.1f}", SigAlsPopMAPp=f"{s_m['p_value']:.0e}",
                          SigTies=f"{ties:.0f}", MixLambda=f"{mx['lambda']:g}",
                          MixR=f"{mx['recall@10']:.4f}", MixMAP=f"{mx['map@10']:.4f}",
                          MixVsPopR=f"{x_r['rel_diff_pct']:.0f}", MixVsPopMAP=f"{x_m['rel_diff_pct']:.0f}",
                          MixVsAlsR=f"{y_r['rel_diff_pct']:.0f}", MixVsAlsMAP=f"{y_m['rel_diff_pct']:.0f}",
                          MixMaxP=f"{max(x_r['p_value'], x_m['p_value'], y_r['p_value'], y_m['p_value']):.0e}",
                          MixSeconds=f"{mx['seconds']:.0f}")
    vmix = an_pick("an_mix", mode="validation", pct=10)
    if m_lines:
        (GEN / "tab_mix.tex").write_text(r"""\begin{table}[t]
\caption{Test sets: ALS (exact scoring), popularity, their weighted reciprocal-rank fusion (mix, $\lambda$ chosen on the 10\% validation period only) and the RP3$\beta$ graph (setting chosen on the same validation period). Last columns: change vs.\ popularity, paired over users (full data: all differences $p<10^{-4}$; mix vs.\ either method $p<10^{-60}$; graph vs.\ any other method $p\approx 0$).}
\label{tab:mix}
\centering
\setlength{\tabcolsep}{3pt}
\begin{tabular}{llrrrr}
\toprule
Data & Method & R@10 & MAP@10 & $\Delta$R & $\Delta$MAP \\
\midrule
""" + "\n".join(m_lines) + r"""
\bottomrule
\end{tabular}
\end{table}
""")
    # graph macros: full-data quality, paired gains, speed by stage, and the tuning gain over the pilot setting
    g100 = [r for r in an_pick("an_method", mode="test", pct=100) if r["method"] == "graph"]
    gt = [r for r in kag if r["experiment"] == "graph_eval" and r.get("mode") == "test" and r.get("pct") == 100
          and gset(r) == GRAPH_R1]
    gv = [r for r in kag if r["experiment"] == "graph_eval" and r.get("mode") == "validation" and r.get("pct") == 10]
    if g100 and gt:
        g, t = g100[-1], gt[-1]
        sig = {(r["a"], r["b"], r["metric"]): r for r in an_pick("an_significance", mode="test", pct=100)}
        rd = lambda b, mt: f"{sig[('graph', b, mt)]['rel_diff_pct']:.0f}"
        macros.update(GraphR=f"{g['recall@10']:.4f}", GraphMAP=f"{g['map@10']:.4f}",
                      GraphVsPopR=rd("popularity", "recall@10"), GraphVsPopMAP=rd("popularity", "map@10"),
                      GraphVsAlsR=rd("als", "recall@10"), GraphVsAlsMAP=rd("als", "map@10"),
                      GraphVsMixR=rd("mix", "recall@10"), GraphVsMixMAP=rd("mix", "map@10"),
                      GraphDistinct=f"{g['distinct_books@10']:,}", GraphSeconds=f"{t['seconds']:.0f}",
                      GraphHistSeconds=f"{t['history_seconds']:.0f}", GraphBuildSeconds=f"{t['build_seconds']:.0f}",
                      GraphScoreSeconds=f"{t['score_seconds']:.0f}", GraphNnzM=f"{t['similarity_nnz'] / 1e6:.1f}",
                      GraphMB=f"{t['similarity_mb']:.0f}", GraphFallback=f"{t['fallback_users']}",
                      GraphAlpha=f"{t['alpha']:g}", GraphBeta=f"{t['beta']:g}", GraphHistory=f"{t['history']}",
                      GraphNeighbours=f"{t['neighbours']}", GraphDecay=f"{t['decay']:g}")
    pilot = [r for r in gv if (r["alpha"], r["beta"], r["history"], r["neighbours"], r["decay"], r["start"])
             == (0.5, 0.6, 200, 100, 0.0, "popular")]
    gv1 = [r for r in gv if r["time"] < ROUND2_START]   # round 1 notebook
    if pilot and gv1:
        macros.update(GraphTuneGain=f"{100 * (max(r['map@10'] for r in gv1) / pilot[-1]['map@10'] - 1):.0f}")
    # round 2 (notebook beyond-ratings-graph2): the best validation setting, its 10% and full test lines
    best2 = [r for r in kag if r["experiment"] == "graph_best" and r["time"] >= ROUND2_START]
    if best2:
        b2 = gset(best2[-1])
        t2 = {r["pct"]: r for r in kag if r["experiment"] == "graph_eval" and r.get("mode") == "test" and gset(r) == b2}
        r1 = {r["pct"]: r for r in kag if r["experiment"] == "graph_eval" and r.get("mode") == "test"
              and gset(r) == GRAPH_R1}
        if 100 in t2 and 10 in t2 and 100 in r1 and 10 in r1:
            f2, f1 = t2[100], r1[100]
            macros.update(GraphTwoR=f"{f2['recall@10']:.4f}", GraphTwoMAP=f"{f2['map@10']:.4f}",
                          GraphTwoTenR=f"{t2[10]['recall@10']:.4f}", GraphTwoTenMAP=f"{t2[10]['map@10']:.4f}",
                          GraphTwoValMAP=f"{best2[-1]['map@10']:.4f}",
                          GraphTwoGainR=f"{100 * (f2['recall@10'] / f1['recall@10'] - 1):.1f}",
                          GraphTwoGainMAP=f"{100 * (f2['map@10'] / f1['map@10'] - 1):.1f}",
                          GraphTwoTenGainMAP=f"{100 * (t2[10]['map@10'] / r1[10]['map@10'] - 1):.0f}",
                          GraphTwoSeconds=f"{f2['seconds']:.0f}", GraphTwoNnzM=f"{f2['similarity_nnz'] / 1e6:.1f}",
                          GraphTwoDistinct=f"{f2['distinct_books@10']:,}",
                          GraphTwoAlpha=f"{b2[0]:g}", GraphTwoBeta=f"{b2[1]:g}", GraphTwoNeighbours=f"{b2[3]}",
                          GraphTwoCatalog=f"{b2[4]:,}", GraphTwoDecay=f"{b2[5]:g}")
    cov = an_pick("an_coverage", mode="test", pct=100)
    if cov:
        cv_lines = [f"{r['catalog_size']:,} & {100 * r['catalog_share']:.2f}\\% & {100 * r['als_top10_in']:.1f}\\% & "
                    f"{100 * r['als_top200_in']:.1f}\\% & {100 * r['test_in']:.1f}\\% \\\\".replace(",", "{,}")
                    for r in sorted(cov, key=lambda r: r["catalog_size"]) if r["catalog_size"] in (1000, 5000, 20000, 100000)]
        (GEN / "tab_coverage.tex").write_text(r"""\begin{table}[t]
\caption{Full test set: share of ALS's top 10, ALS's 200 candidates and the test books that lie among the $N$ books added most in the 62 days before the cutoff.}
\label{tab:coverage}
\centering
\setlength{\tabcolsep}{3pt}
\begin{tabular}{rrrrr}
\toprule
$N$ & Catalog & ALS top 10 & ALS top 200 & Test books \\
\midrule
""" + "\n".join(cv_lines) + r"""
\bottomrule
\end{tabular}
\end{table}
""")
        c20 = next(r for r in cov if r["catalog_size"] == 20000)
        macros.update(CovTopTen=f"{100 * c20['als_top10_in']:.1f}", CovTest=f"{100 * c20['test_in']:.0f}")

# Cold-start users (12_cold_start.py, local): popularity for users with no history
cold = pick("cold_start_popularity", dataset="interactions", pct=100)
if cold:
    c = cold[-1]
    macros.update(ColdPopUsers=f"{c['eval_users']:,}", ColdPopR=f"{c['recall@10']:.4f}", ColdPopMAP=f"{c['map@10']:.4f}")

# Table VI: rank x alpha grid on the validation period (06_tune_als.py on Kaggle), MAP@10 (Recall@10)
grid = {(r["rank"], r["alpha"]): r for r in kpick("als_tune", dataset="interactions", pct=10)
        if not r.get("weighted") and r.get("reg") == 0.1}
if grid:
    ranks = sorted({k[0] for k in grid})
    alphas = sorted({k[1] for k in grid})
    best = max(grid.values(), key=lambda r: r["map@10"])
    g_lines = []
    for rk in ranks:
        cells = []
        for a in alphas:
            r = grid.get((rk, a))
            if not r:
                cells.append("--")
                continue
            cell = f"{r['map@10']:.4f} ({r['recall@10']:.4f})"
            cells.append(f"\\textbf{{{cell}}}" if r is best else cell)
        train = st.mean(grid[(rk, a)]["train_seconds"] for a in alphas if (rk, a) in grid)
        g_lines.append(f"{rk} & " + " & ".join(cells) + f" & {train:.0f} \\\\")
    tp_k = kpick("popularity_tune", dataset="interactions", pct=10)
    pop_note = (f" Popularity: {tp_k[-1]['map@10']:.4f} ({tp_k[-1]['recall@10']:.4f})." if tp_k else "")
    (GEN / "tab_tune_grid.tex").write_text(r"""\begin{table}[t]
\caption{Validation MAP@10 (Recall@10), 10\% sample, Jul--Aug 2017, reg 0.1, 10 iterations, one 4-vCPU Kaggle machine. Train: mean seconds per model.""" + pop_note + r"""}
\label{tab:tunegrid}
\centering
\setlength{\tabcolsep}{2.5pt}
\scriptsize
\begin{tabular}{r""" + "r" * len(alphas) + r"""r}
\toprule
Rank & """ + " & ".join(f"$\\alpha{{=}}{a:g}$" for a in alphas) + r""" & Train \\
\midrule
""" + "\n".join(g_lines) + r"""
\bottomrule
\end{tabular}
\end{table}
""")
    macros.update(GridN=str(len(grid)), GridBestRank=str(best["rank"]), GridBestAlpha=f"{best['alpha']:g}",
                  GridBestMAP=f"{best['map@10']:.4f}", GridBestR=f"{best['recall@10']:.4f}")

# Table VII: behavior weights on the validation period (06_tune_als.py on Colab, rank 32, alpha 10)
colab_path = RES / "metrics_colab.jsonl"
colab = [json.loads(l) for l in open(colab_path)] if colab_path.exists() else []
wts = [r for r in colab if r["experiment"] == "als_tune" and r.get("pct") == 10 and r.get("rank") == 32
       and r.get("alpha") == 10.0]
if wts:
    plain = next((r for r in wts if not r.get("weighted")), None)
    w_lines = []
    for r in sorted(wts, key=lambda r: (r.get("weighted"), r["w_read"], r["w_rating"], r["w_review"])):
        d = (f"{100 * (r['map@10'] / plain['map@10'] - 1):+.1f}\\%".replace("-", "$-$")
             if plain and r is not plain else "--")
        w_lines.append(f"{r['w_read']:g}, {r['w_rating']:g}, {r['w_review']:g} & {r['recall@10']:.4f} & "
                       f"{r['map@10']:.4f} & {d} \\\\")
    cp = [r for r in colab if r["experiment"] == "popularity_tune" and r.get("pct") == 10]
    if cp:
        w_lines += ["\\midrule", f"Popularity & {cp[-1]['recall@10']:.4f} & {cp[-1]['map@10']:.4f} & \\\\"]
    (GEN / "tab_weights.tex").write_text(r"""\begin{table}[t]
\caption{Behavior-weighted confidence $1 + w_r\,\mathrm{read} + w_s\,[\mathrm{rating}\ge4] + w_v\,\mathrm{reviewed}$ (signals dated before the cutoff only). Validation period, 10\% sample, rank 32, $\alpha{=}10$, reg 0.1.}
\label{tab:weights}
\centering
\scriptsize
\begin{tabular}{lrrr}
\toprule
$w_r, w_s, w_v$ & R@10 & MAP@10 & $\Delta$MAP \\
\midrule
""" + "\n".join(w_lines) + r"""
\bottomrule
\end{tabular}
\end{table}
""")
    if plain:
        worst = min(r["map@10"] for r in wts if r is not plain)
        least = max(r["map@10"] for r in wts if r is not plain)
        macros.update(WeightsN=str(len(wts) - 1),
                      WeightsMinDrop=f"{100 * (1 - least / plain['map@10']):.0f}",
                      WeightsMaxDrop=f"{100 * (1 - worst / plain['map@10']):.0f}")

# ---------- Figure 1: monthly shelf additions and read share (one column, same style as the EDA) ----------
import sys
sys.path.insert(0, str(HERE.parent / "src"))
from eda_figures import fig_adds  # noqa: E402
fig_adds(pd.read_csv(RES / "eda_interactions" / "per_month.csv"), GEN / "fig_adds.pdf", width=3.4, height=1.6, base=7, titles=False)

lt = json.loads((RES / "eda_interactions" / "long_tail.json").read_text())
ov = pd.read_csv(RES / "eda_interactions" / "overall.csv").iloc[0]
macros.update(Users=f"{int(ov.users):,}", Books=f"{int(ov.books):,}",
              ReadRate=f"{100 * ov.read_rate:.0f}", RatedRate=f"{100 * ov.rated_rate:.0f}",
              TopBookShare=f"{100 * lt['book_id']['top1pct_share']:.0f}",
              TopUserShare=f"{100 * lt['user_id']['top10pct_share']:.0f}",
              BookMedian=str(lt["book_id"]["median"]), UserMedian=str(lt["user_id"]["median"]))

(GEN / "numbers.tex").write_text("".join(
    f"\\newcommand{{\\{k}}}{{{v.replace(',', '{,}')}}}\n" for k, v in macros.items()))
print("\n".join(f"{k} = {v}" for k, v in macros.items()))
