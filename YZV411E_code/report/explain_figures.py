"""Titles and figures for the explained example users (src/16_explain.py output), for the presentation guides.

Step 1 (--names): adds title and first author to every book of an explain file from the raw Goodreads metadata (the
2 GB books file is streamed once, only the needed books are parsed; --names-from reuses the titles of an earlier
named file instead) and writes <file>_named.json plus a readable .md with every user.
Step 2 (--user <id>, on a file written with 16_explain.py --users): draws for that reader
  docs/figures/fig_example_walk.png  the walk as a piece of the real graph: recent books -> readers who have both
                                     -> recommended books the reader really added, with the reader counts;
  docs/figures/fig_example_list.png  the graph's top 10 next to popularity's top 10, added books marked.
Usage: python report/explain_figures.py --names [--raw <folder with book_id_map.csv and goodreads_*.json.gz>]
       python report/explain_figures.py --file results/explain_interactions_p100_selected.json --names \
           --names-from results/explain_interactions_p100_named.json
       python report/explain_figures.py --file results/explain_interactions_p100_selected.json --user 834794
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
ap.add_argument("--names-from", default=None, help="named explain file whose titles cover this file's books")
ap.add_argument("--user", type=int)
args = ap.parse_args()
src = Path(args.file)
named = src.with_name(src.stem + "_named.json")


def needed_books(d):
    need = set()
    for u in d["users"]:
        need.update(u["targets"], u["popularity"], (b["book_id"] for b in u["recent"]),
                    (g["book_id"] for g in u["graph"]), map(int, u["weights"]))
        for g in u["graph"]:
            need.update(p["source"] for p in g.get("paths", []))
        for h in u["hits"]:
            need.update(p["source"] for p in h["paths"])
    return need


def titles_from_metadata(need):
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
    return names


def add_names():
    d = json.loads(src.read_text())
    need = needed_books(d)
    if args.names_from:
        known = json.loads(Path(args.names_from).read_text())["names"]
        missing = [b for b in need if str(b) not in known]
        if missing:
            raise SystemExit(f"{len(missing)} books have no title in {args.names_from}: run without --names-from")
        names = {str(b): known[str(b)] for b in need}
    else:
        names = titles_from_metadata(need)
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


def short(title, width=24, lines=2):
    """Title without the series note in brackets, wrapped for a card."""
    base = re.sub(r"\s*\([^)]*#[^)]*\)\s*$", "", title).strip()
    num = re.search(r"#\s*([\d.]+)\)\s*$", title)
    if num:
        base += f" (#{num.group(1)})"
    return "\n".join(textwrap.wrap(base, width)[:lines])


def draw(uid):
    from figstyle import (AQUA, BLUE, BLUE_D, BLUE_T, INK, INK2, ORANGE, ORANGE_T, SLATE_T, arrow, canvas, card,
                          plt, save)
    d = json.loads(named.read_text())
    names = d["names"]
    u = next(x for x in d["users"] if x["user_id"] == uid)
    title = lambda b: names[str(b)]["title"]
    rank = {g["book_id"]: r for r, g in enumerate(u["graph"], 1)}
    paths = []                                                  # (source, hit, co-readers) per hit, strongest path
    for h in u["hits"][:3]:
        g = next(x for x in u["graph"] if x["book_id"] == h["book_id"])
        p = g["paths"][0]
        paths.append((p["source"], h["book_id"], p["coreaders"], p["readers_source"], p["readers_target"],
                      p["share"]))
    sources = list(dict.fromkeys(p[0] for p in paths))

    # Figure 1: the walk on the real graph
    fig, ax = canvas(15, 8.0, 15, 8.0)
    ax.text(0.15, 7.8, "How the graph connected the lines for one real reader", fontsize=21, fontweight="bold",
            va="top")
    ax.text(0.15, 7.25, f"Test user with {u['shelf_size']} books on the shelf before 1 Sep 2017.  ✓ = really added "
            "in Sep–Nov.", fontsize=15, color=INK2, va="top")
    for x, t in ((0.15, "Read recently"), (5.75, "Readers who have both"), (10.45, "Recommended by the graph")):
        ax.text(x, 6.75, t, fontsize=17, fontweight="bold", color=BLUE_D)
    yt = {}
    for k, (_, h, *_rest) in enumerate(paths):                  # recommended books, one row each
        y = 5.55 - k * 2.05
        yt[h] = y
        card(ax, 10.45, y - 0.75, 4.4, 1.5, "", fill=BLUE)
        ax.text(10.65, y + 0.2, short(title(h), 26), fontsize=15.5, color="white", fontweight="bold", va="center")
        ax.text(10.65, y - 0.5, f"#{rank[h]} of 10   ✓ added", fontsize=14.5, color="white", va="center")
    ys = {}
    for s in sources:                                           # each recent book next to the books it led to
        y = sum(yt[h] for s_, h, *_r in paths if s_ == s) / sum(1 for p in paths if p[0] == s)
        ys[s] = y
        n_read = next(p[3] for p in paths if p[0] == s)
        card(ax, 0.15, y - 0.75, 4.3, 1.5, "", fill=BLUE_T)
        ax.text(0.35, y + 0.2, short(title(s), 28), fontsize=15.5, fontweight="bold", va="center")
        ax.text(0.35, y - 0.5, f"{n_read:,} readers", fontsize=14.5, color=INK, va="center")
    top = max(p[2] for p in paths)
    for s, h, co, rs, rt, share in paths:
        y0, y1 = ys[s], yt[h]
        lw = 2.5 + 9 * co / top
        arrow(ax, (4.5, y0), (6.0, y1), color=AQUA, lw=lw, style="-", z=1)
        arrow(ax, (8.9, y1), (10.4, y1), color=AQUA, lw=lw, style="-|>", ms=22, z=1)
        card(ax, 6.0, y1 - 0.62, 2.9, 1.24, "", fill=AQUA, r=0.55)
        ax.text(7.45, y1 + 0.17, f"{co:,}", ha="center", va="center", fontsize=22, color="white", fontweight="bold")
        ax.text(7.45, y1 - 0.33, f"{co / rs:.0%} of its readers", ha="center", va="center", fontsize=13.5,
                color="white", fontweight="bold")
    ax.text(0.15, 0.1, "Line width = number of readers who have both books among their last 50.  The graph "
            "divides by each book's popularity, so it does not just push bestsellers.", fontsize=13.5, color=INK2)
    save(fig, "fig_example_walk.png")

    # Figure 2: graph top 10 next to popularity top 10
    fig, ax = canvas(15, 8.0, 15, 8.0)
    ax.text(0.15, 7.75, f"Same reader: {len(u['targets'])} books added in Sep–Nov", fontsize=21, fontweight="bold",
            va="top")
    ax.text(0.15, 7.2, "The graph's list follows this reader's recent books; popularity gives everyone the same list",
            fontsize=15, color=INK2, va="top")
    for x, t, col in ((0.15, "Graph RP3β", BLUE_D), (7.7, "Popularity (last 62 days)", INK2)):
        ax.text(x, 6.45, t, fontsize=17, fontweight="bold", color=col)
    for col_x, books, hitc, hitt in ((0.15, [g["book_id"] for g in u["graph"]], BLUE, BLUE_T),
                                     (7.7, u["popularity"], INK2, SLATE_T)):
        for r, b in enumerate(books, 1):
            y = 6.15 - r * 0.52
            hit = b in u["targets"]
            card(ax, col_x, y - 0.24, 7.1, 0.5, "", fill=hitc if hit else hitt, r=0.08)
            label = f"{r:>2}.  " + textwrap.shorten(re.sub(r"\s*\([^)]*#[^)]*\)\s*$", "", title(b)), 46,
                                                    placeholder="…")
            ax.text(col_x + 0.2, y, label + ("   ✓" if hit else ""), fontsize=14.5, va="center",
                    color="white" if hit else INK, fontweight="bold" if hit else "normal")
    n_g = sum(g["book_id"] in u["targets"] for g in u["graph"])
    n_p = sum(b in u["targets"] for b in u["popularity"])
    ax.text(0.15, 0.25, f"Added: {n_g} of the graph's 10, {n_p} of popularity's 10.", fontsize=15, color=INK,
            fontweight="bold")
    save(fig, "fig_example_list.png")


if args.names:
    add_names()
if args.user:
    draw(args.user)
