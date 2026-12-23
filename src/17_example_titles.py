"""Example recommendations with titles, for readers of the results.

Reads results/examples_<name>_p<pct>_test.json written by src/11_analysis.py --examples (book ids only) and adds
title, first author and top genre from the raw Goodreads metadata. The 2 GB books file is streamed once and only
the needed books are parsed, so this needs little memory.

Writes results/examples_<...>.md.
Usage: python src/17_example_titles.py results/examples_interactions_p100_test.json [--raw <folder with the .json.gz>]
"""
import argparse
import csv
import gzip
import json
import os
import re
from pathlib import Path

DATA = os.environ.get("GOODREADS_DATA", Path(__file__).resolve().parents[1] / "data")
ap = argparse.ArgumentParser()
ap.add_argument("examples")
ap.add_argument("--raw", default=str(DATA), help="folder with book_id_map.csv and goodreads_*.json.gz")
args = ap.parse_args()
raw = Path(args.raw)
ex = json.loads(Path(args.examples).read_text())
# columns shown: the graph list is there only when 11_analysis ran with --graph-from-validation
METHODS = [(k, n) for k, n in (("als", "ALS"), ("popularity", "Popularity"), ("mix", "Mix"), ("graph", "Graph"))
           if k in ex["users"][0]]

need = set()
for u in ex["users"]:
    for key in ("recent_shelf", "targets", *(k for k, _ in METHODS)):
        need.update(u[key])

# our integer book ids are the row numbers of book_id_map.csv; the metadata uses Goodreads' own ids
gr_of = {}
with open(raw / "book_id_map.csv") as f:
    for row in csv.DictReader(f):
        if int(row["book_id_csv"]) in need:
            gr_of[int(row["book_id_csv"])] = row["book_id"]
want = set(gr_of.values())
print(f"{len(need)} books needed, {len(want)} mapped", flush=True)

id_re = re.compile(r'"book_id": "(\d+)"')
meta = {}
with gzip.open(raw / "goodreads_books.json.gz", "rt", encoding="utf-8") as f:
    for line in f:
        m = id_re.search(line)
        if m and m.group(1) in want:
            b = json.loads(line)
            meta[b["book_id"]] = {"title": b.get("title_without_series") or b.get("title"),
                                  "series_title": b.get("title"),
                                  "author_id": (b.get("authors") or [{}])[0].get("author_id"),
                                  "year": b.get("publication_year")}
            if len(meta) == len(want):
                break
authors_needed = {m["author_id"] for m in meta.values() if m["author_id"]}
authors = {}
with gzip.open(raw / "goodreads_book_authors.json.gz", "rt", encoding="utf-8") as f:
    for line in f:
        a = json.loads(line)
        if a["author_id"] in authors_needed:
            authors[a["author_id"]] = a["name"]
genres = {}
with gzip.open(raw / "goodreads_book_genres_initial.json.gz", "rt", encoding="utf-8") as f:
    for line in f:
        m = id_re.search(line)
        if m and m.group(1) in want:
            g = json.loads(line)["genres"]
            genres[m.group(1)] = max(g, key=g.get).split(",")[0] if g else ""


def label(book):
    gid = gr_of.get(book)
    m = meta.get(gid, {})
    title = m.get("series_title") or m.get("title") or f"book {book}"
    return title, authors.get(m.get("author_id"), ""), genres.get(gid, "")


md = [f"# Example recommendations ({ex['pct']}% sample, {ex['mode']} set)", "",
      f"ALS rank {ex['rank']}, alpha {ex['alpha']}; mix lambda {ex['lambda']}. Users: {ex['selection']}.",
      "Books marked ✓ were really added by the user in the test period.", ""]
for u in ex["users"]:
    hits = set(u["targets"])
    md += [f"## User {u['user_id']}", "", "**Last 10 books on the shelf before the cutoff:**", ""]
    md += [f"- {t} ({a}; {g})" for t, a, g in map(label, u["recent_shelf"])]
    md += ["", "| Rank | " + " | ".join(n for _, n in METHODS) + " |", "|---" * (len(METHODS) + 1) + "|"]
    for r in range(10):
        cells = []
        for key, _ in METHODS:
            if r < len(u[key]):
                b = u[key][r]
                cells.append(("✓ " if b in hits else "") + label(b)[0])
            else:
                cells.append("")
        md.append(f"| {r + 1} | " + " | ".join(cells) + " |")
    md += ["", "**Added in the test period:** " + "; ".join(label(b)[0] for b in u["targets"]), ""]
out_md = Path(args.examples).with_suffix(".md")
out_md.write_text("\n".join(md), encoding="utf-8")
print(f"wrote {out_md}", flush=True)

