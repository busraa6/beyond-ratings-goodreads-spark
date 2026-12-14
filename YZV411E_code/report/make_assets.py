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


def kpick(exp, **kw):
    return [r for r in kag if r["experiment"] == exp and all(r.get(k) == v for k, v in kw.items())]


# Table V: top-K scoring methods (10_fast_scoring.py). "Cand." = candidate generation only; "Total" adds the
# shelf filter and evaluation, which is what als_exact_scoring measured on the laptop and on Dataproc.
fast_lines = []


def fast_row(label, pct, cores, cand, total, r):
    c = f"{cand:.0f}" if cand is not None else "--"
    return f"{label} & {pct}\\% & {cores} & {c} & {total:.0f} & {r['recall@10']:.4f} & {r['map@10']:.4f} \\\\"


for pct in (10, 100):
    if pct == 100:
        lap = pick("als_exact_scoring", dataset="interactions", pct=100, master=L, blocks=20, rank=32)
        sev = pick("als_exact_scoring", dataset="interactions", pct=100, master=D7, blocks=28, rank=32)
        if fast_lines:
            fast_lines.append("\\midrule")
        if lap:
            fast_lines.append(fast_row("Spark, laptop", 100, "10", None, lap[-1]["seconds"], lap[-1]))
        if sev:
            fast_lines.append(fast_row("Spark, Dataproc 7w", 100, "28", None,
                                       st.mean(r["seconds"] for r in sev), sev[-1]))
    for method, n, label in (("spark", None, "Spark"), ("broadcast", None, "Broadcast"),
                             ("popular", 20000, "Popular 20k"), ("popular", 50000, "Popular 50k")):
        kw = dict(dataset="interactions", pct=pct, rank=32, alpha=10.0, method=method)
        if n:
            kw["catalog_size"] = n
        fs = kpick("fast_scoring", **kw)
        if fs:
            f = fs[-1]
            fast_lines.append(fast_row(f"{label}, Kaggle", pct, "4", f["score_seconds"], f["seconds"], f))
if fast_lines:
    (GEN / "tab_fast_scoring.tex").write_text(r"""\begin{table}[t]
\caption{Top-200 candidate generation for ALS (rank 32, $\alpha{=}10$, seed 42). Seconds. Cand.: candidate generation only; Total: incl.\ shelf filter and evaluation. Popular $N$: exact scores over the $N$ books added most in the 62 days before the cutoff. Laptop and Dataproc rows: Table~\ref{tab:scaling}.}
\label{tab:fast}
\centering
\setlength{\tabcolsep}{3pt}
\begin{tabular}{lrrrrrr}
\toprule
Method & Data & Cores & Cand. & Total & R@10 & MAP@10 \\
\midrule
""" + "\n".join(fast_lines) + r"""
\bottomrule
\end{tabular}
\end{table}
""")

ftr = kpick("fast_als_train", dataset="interactions", pct=100, rank=32)
fb = kpick("fast_scoring", dataset="interactions", pct=100, rank=32, method="broadcast")
fp = kpick("fast_scoring", dataset="interactions", pct=100, rank=32, method="popular", catalog_size=20000)
sev = pick("als_exact_scoring", dataset="interactions", pct=100, master=D7, blocks=28, rank=32)
if ftr and fb and fp:
    macros.update(KagFullTrain=f"{ftr[-1]['seconds']:.0f}", KagFullBooks=f"{ftr[-1]['books']:,}",
                  KagFullUsers=f"{ftr[-1]['eval_users_scored']:,}",
                  KagFullBcastCand=f"{fb[-1]['score_seconds']:.0f}", KagFullBcastTotal=f"{fb[-1]['seconds']:.0f}",
                  KagFullPopCand=f"{fp[-1]['score_seconds']:.0f}", KagFullPopTotal=f"{fp[-1]['seconds']:.0f}",
                  KagFullPopR=f"{fp[-1]['recall@10']:.4f}", KagFullPopMAP=f"{fp[-1]['map@10']:.4f}",
                  KagFullBookShare=f"{100 * 20000 / ftr[-1]['books']:.1f}",
                  KagFullEndToEndMin=f"{(ftr[-1]['seconds'] + fp[-1]['seconds']) / 60:.0f}")
    if sev:
        s7 = st.mean(r["seconds"] for r in sev)
        tr7 = pick("als_train", dataset="interactions", pct=100, master=D7, blocks=28, rank=32)
        macros.update(KagPopVsSeven=f"{s7 / fp[-1]['seconds']:.0f}", KagBcastVsSeven=f"{s7 / fb[-1]['seconds']:.1f}")
        if tr7:
            macros["SevenEndToEndMin"] = f"{(st.mean(r['seconds'] for r in tr7) + s7) / 60:.0f}"
for rank, alpha, key in ((32, 10.0, "TenThirtyTwo"), (64, 1.0, "TenSixtyFour")):
    by = {r["method"] + str(r.get("catalog_size") or ""): r
          for r in kpick("fast_scoring", dataset="interactions", pct=10, rank=rank, alpha=alpha)}
    if "spark" in by and "broadcast" in by and "popular20000" in by:
        sp_, bc_, po_ = by["spark"]["score_seconds"], by["broadcast"]["score_seconds"], by["popular20000"]["score_seconds"]
        macros.update(**{f"Kag{key}Spark": f"{sp_:.0f}", f"Kag{key}Bcast": f"{bc_:.0f}", f"Kag{key}Pop": f"{po_:.0f}",
                         f"Kag{key}BcastX": f"{sp_ / bc_:.1f}", f"Kag{key}PopX": f"{sp_ / po_:.0f}"})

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
