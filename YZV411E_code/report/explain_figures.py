"""Titles and figures for the explained example users (src/16_explain.py output), for the presentation guide.

Step 1 (--names): adds title and first author to every book in results/explain_<name>_p<pct>.json from the raw
Goodreads metadata (the 2 GB books file is streamed once, only the needed books are parsed) and writes
results/explain_<name>_p<pct>_named.json plus a readable .md with every kept user.
Step 2 (--user <id>): draws, for one user of the named file,
  docs/figures/fig_example_user.png  the user's recent books -> the graph's top 10 (hits marked), with the
                                     contribution of each recent book to the first hit;
  docs/figures/fig_graph_piece.png   the strongest path as a small piece of the real graph: user -> recent book ->
                                     co-readers -> recommended book.
Usage: python report/explain_figures.py --names [--raw <folder with book_id_map.csv and goodreads_*.json.gz>]
       python report/explain_figures.py --user 123456
"""
import argparse
import csv
import gzip
import json
import re
import textwrap
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
ap = argparse.ArgumentParser()
ap.add_argument("--file", default=str(ROOT / "results" / "explain_interactions_p100.json"))
ap.add_argument("--raw", default=str(HERE.parents[1]))
ap.add_argument("--names", action="store_true")
ap.add_argument("--user", type=int)
args = ap.parse_args()
src = Path(args.file)
named = src.with_name(src.stem + "_named.json")


def add_names():
    d = json.loads(src.read_text())
    need = set()
    for u in d["users"]:
        need.update(u["targets"], u["popularity"], (b["book_id"] for b in u["recent"]),
                    (g["book_id"] for g in u["graph"]), map(int, u["weights"]))
        for h in u["hits"]:
            need.update(p["source"] for p in h["paths"])
    raw = Path(args.raw)
    gr_of = {}
    with open(raw / "book_id_map.csv") as f:
        for row in csv.DictReader(f):
            if int(row["book_id_csv"]) in need:
                gr_of[int(row["book_id_csv"])] = row["book_id"]
    want = set(gr_of.values())
    id_re = re.compile(r'"book_id": "(\d+)"')
    meta = {}
    with gzip.open(raw / "goodreads_books.json.gz", "rt", encoding="utf-8") as f:
        for line in f:
            m = id_re.search(line)
            if m and m.group(1) in want:
                b = json.loads(line)
                meta[b["book_id"]] = {"title": b.get("title") or b.get("title_without_series"),
                                      "author_id": (b.get("authors") or [{}])[0].get("author_id")}
                if len(meta) == len(want):
                    break
    need_a = {m["author_id"] for m in meta.values() if m["author_id"]}
    authors = {}
    with gzip.open(raw / "goodreads_book_authors.json.gz", "rt", encoding="utf-8") as f:
        for line in f:
            a = json.loads(line)
            if a["author_id"] in need_a:
                authors[a["author_id"]] = a["name"]
    names = {}
    for bid in need:
        m = meta.get(gr_of.get(bid), {})
        names[str(bid)] = {"title": m.get("title", f"book {bid}"), "author": authors.get(m.get("author_id"), "")}
    d["names"] = names
    named.write_text(json.dumps(d, indent=1, ensure_ascii=False))
    t = lambda b: names[str(b)]["title"]
    lines = [f"# Explained graph recommendations ({d['pct']}% data, test set)", "",
             f"Setting: {d['setting']}. Scored {d['users_scored']} users, kept {d['users_with_hit']} with a hit.", ""]
    for u in d["users"]:
        lines += [f"## User {u['user_id']} (shelf {u['shelf_size']} books, {len(u['targets'])} test books)", "",
                  "Recent books (latest first): " + "; ".join(t(b["book_id"]) for b in u["recent"][:8]), "",
                  "| Rank | Graph | Score | Popularity |", "|---|---|---|---|"]
        for r, (g, p) in enumerate(zip(u["graph"], u["popularity"]), 1):
            hit = lambda b: "✓ " if b in u["targets"] else ""
            lines.append(f"| {r} | {hit(g['book_id'])}{t(g['book_id'])} | {g['score']:.4f} | {hit(p)}{t(p)} |")
        for h in u["hits"]:
            lines += ["", f"Hit **{t(h['book_id'])}** (rank {h['rank']}) came from: " +
                      "; ".join(f"{t(p['source'])} ({p['share']:.0%})" for p in h["paths"])]
        sp = u.get("strongest_path")
        if sp:
            lines += ["", f"Strongest path: {t(sp['source'])} -> {sp['coreaders']:,} co-readers -> {t(sp['target'])} "
                          f"(readers: {sp['readers_source']:,} and {sp['readers_target']:,})"]
        lines.append("")
    named.with_suffix(".md").write_text("\n".join(lines), encoding="utf-8")
    print("wrote", named, "and", named.with_suffix(".md"))


def draw(uid):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

    BLUE, ORANGE, GRAY, LIGHT, INK, INK2 = "#257de0", "#f47230", "#a3a3a3", "#e6e6e6", "#191919", "#666666"
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10.5, "savefig.dpi": 200,
                         "savefig.bbox": "tight", "savefig.facecolor": "white"})
    d = json.loads(named.read_text())
    names = d["names"]
    u = next(x for x in d["users"] if x["user_id"] == uid)
    short = lambda b, n=38: textwrap.shorten(names[str(b)]["title"], n, placeholder="…")
    out = ROOT / "docs" / "figures"
    hit = u["hits"][0]
    paths = hit["paths"]

    # Figure A: recent books -> graph top 10
    fig, ax = plt.subplots(figsize=(13, 6.2))
    ax.set_xlim(0, 13)
    ax.set_ylim(-0.6, 10.6)
    ax.axis("off")
    src_books = [p["source"] for p in paths]
    recent = [b["book_id"] for b in u["recent"] if b["in_graph"]][:8]
    left = list(dict.fromkeys(src_books + recent))[:8]
    yl = {b: 10 - i * 1.3 for i, b in enumerate(left)}
    yr = {g["book_id"]: 10 - i * 1.08 for i, g in enumerate(u["graph"])}
    ax.text(0.1, 10.55, "User's recent books (walk starts here)", fontweight="bold", fontsize=11.5, color=INK)
    ax.text(8.0, 10.55, "Graph's top 10 for the user", fontweight="bold", fontsize=11.5, color=INK)
    rank_of = {b["book_id"]: b["recency"] for b in u["recent"]}
    for b, y in yl.items():
        c = BLUE if b in src_books else GRAY
        ax.add_patch(FancyBboxPatch((0.1, y - 0.42), 4.6, 0.8, boxstyle="round,pad=0,rounding_size=0.12",
                                    facecolor="white", edgecolor=c, linewidth=1.6))
        rec = rank_of.get(b)
        ax.text(0.25, y, short(b, 44), va="center", fontsize=10, color=INK)
        ax.text(4.6, y - 0.28, ("latest" if rec == 0 else "1 book ago" if rec == 1 else f"{rec} books ago"), va="center", ha="right",
                fontsize=8.5, color=INK2)
    for r, g in enumerate(u["graph"], 1):
        b, y = g["book_id"], yr[g["book_id"]]
        is_hit = b in u["targets"]
        ax.add_patch(FancyBboxPatch((8.0, y - 0.38), 4.9, 0.72, boxstyle="round,pad=0,rounding_size=0.12",
                                    facecolor="#e9f2fc" if is_hit else "white",
                                    edgecolor=BLUE if is_hit else LIGHT, linewidth=1.6 if is_hit else 1))
        ax.text(8.15, y, f"{r:>2}. {short(b, 40)}", va="center", fontsize=10, color=INK,
                fontweight="bold" if is_hit else "normal")
        if is_hit:
            ax.text(12.8, y, "added ✓", va="center", ha="right", fontsize=9, color=BLUE, fontweight="bold")
    top = max(p["contribution"] for p in paths)
    for p in paths:
        ax.add_patch(FancyArrowPatch((4.75, yl[p["source"]]), (7.95, yr[hit["book_id"]]),
                                     connectionstyle="arc3,rad=0.0", arrowstyle="-|>", mutation_scale=12,
                                     color=BLUE, alpha=0.35 + 0.6 * p["contribution"] / top,
                                     linewidth=1 + 5 * p["contribution"] / top))
        ym = (yl[p["source"]] + yr[hit["book_id"]]) / 2
        ax.text(6.35, ym + 0.12, f"{p['share']:.0%}", fontsize=9, color=INK, ha="center",
                bbox=dict(boxstyle="round,pad=0.15", facecolor="white", edgecolor="none"))
    ax.text(0.1, -0.45, f"Line width = how much each recent book contributes to the score of the hit "
                        f"(sum over all {len(u['weights'])} recent books). Recent books weigh more (half-life 15 books).",
            fontsize=9.5, color=INK2)
    fig.savefig(out / "fig_example_user.png")
    plt.close(fig)

    # Figure B: the strongest path as a piece of the graph
    sp = u["strongest_path"]
    fig, ax = plt.subplots(figsize=(13, 4.6))
    ax.set_xlim(0, 13)
    ax.set_ylim(0, 4.6)
    ax.axis("off")

    def node(x, y, text, c, w=2.6, h=0.75, fill="white", bold=False):
        ax.add_patch(FancyBboxPatch((x - w / 2, y - h / 2), w, h, boxstyle="round,pad=0,rounding_size=0.15",
                                    facecolor=fill, edgecolor=c, linewidth=1.8))
        ax.text(x, y, text, ha="center", va="center", fontsize=9.8, color=INK, fontweight="bold" if bold else "normal")

    def edge(a, b, c=GRAY, lw=1.4):
        ax.add_patch(FancyArrowPatch(a, b, arrowstyle="-|>", mutation_scale=11, color=c, linewidth=lw,
                                     shrinkA=2, shrinkB=2))

    node(1.4, 2.3, f"User {uid}\n({u['shelf_size']} books on shelf)", GRAY, w=2.5, h=0.95)
    node(4.6, 2.3, textwrap.fill(names[str(sp["source"])]["title"], 26), BLUE, w=3.0, h=1.15)
    node(11.4, 2.3, textwrap.fill(names[str(sp["target"])]["title"], 24), BLUE, w=2.9, h=1.15, fill="#e9f2fc", bold=True)
    edge((2.65, 2.3), (3.1, 2.3), BLUE, 2)
    readers = sp["sample"][:5]
    ys = [3.9, 3.1, 2.3, 1.5, 0.7][:len(readers)]
    for r, y in zip(readers, ys):
        node(8.0, y, f"reader #{r['user_id']}  ({r['recent_books']} recent books)", GRAY, w=3.3, h=0.55)
        edge((6.1, 2.3), (6.35, y), GRAY, 1.1)
        edge((9.65, y), (9.95, 2.3), GRAY, 1.1)
    ax.text(8.0, 0.12, f"{sp['coreaders']:,} readers have both books among their last {d['setting']['history']} books",
            ha="center", fontsize=9.8, color=INK, fontweight="bold")
    ax.text(4.6, 1.35, f"{sp['readers_source']:,} readers", ha="center", fontsize=9, color=INK2)
    ax.text(11.4, 1.35, f"{sp['readers_target']:,} readers", ha="center", fontsize=9, color=INK2)
    ax.text(2.88, 2.6, "step 1", ha="center", fontsize=9, color=INK2)
    ax.text(6.25, 4.35, "step 2: to its readers", ha="center", fontsize=9, color=INK2)
    ax.text(9.8, 4.35, "step 3: to their books", ha="center", fontsize=9, color=INK2)
    fig.savefig(out / "fig_graph_piece.png")
    plt.close(fig)
    print("wrote", out / "fig_example_user.png", "and", out / "fig_graph_piece.png")


if args.names:
    add_names()
if args.user:
    draw(args.user)
