"""Example recommendations with titles, for the report (NEXT_STEPS.md step 8).

Reads results/examples_<name>_p<pct>_test.json written by src/11_analysis.py --examples (book ids only) and adds
title, first author and top genre from the raw Goodreads metadata. The 2 GB books file is streamed once and only
the needed books are parsed, so this needs little memory.

Writes results/examples_<...>.md (readable) and report/generated/tab_examples.tex (one user per block).
Usage: python report/examples.py results/examples_interactions_p10_test.json [--raw <folder with the .json.gz>]
"""
import argparse
import csv
import gzip
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
ap = argparse.ArgumentParser()
ap.add_argument("examples")
ap.add_argument("--raw", default=str(HERE.parents[1]), help="folder with book_id_map.csv and goodreads_*.json.gz")
ap.add_argument("--users", type=int, default=2, help="users shown in the LaTeX table")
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


def tex(s, n=38):
    s = s if len(s) <= n else s[:n - 1].rstrip() + "…"
    for a, b in (("\\", r"\textbackslash{}"), ("&", r"\&"), ("%", r"\%"), ("$", r"\$"), ("#", r"\#"),
                 ("_", r"\_"), ("{", r"\{"), ("}", r"\}"), ("~", r"\textasciitilde{}"), ("^", r"\^{}"),
                 ("…", r"\ldots{}")):
        s = s.replace(a, b)
    return s


W = 38 if len(METHODS) <= 3 else 30    # title width per column
rows = []
for u in ex["users"][:args.users]:
    hits = set(u["targets"])
    recent = "; ".join(tex(label(b)[0], 30) for b in u["recent_shelf"][:4])
    rows.append(r"\multicolumn{" + str(len(METHODS)) + r"}{l}{\textit{User " + str(u["user_id"]) + r" recently shelved:} " + recent + r"} \\")
    rows.append(r"\midrule")
    for r in range(10):
        cells = []
        for key, _ in METHODS:
            b = u[key][r] if r < len(u[key]) else None
            cells.append("" if b is None else (r"\textbf{" + tex(label(b)[0], W) + "}" if b in hits else tex(label(b)[0], W)))
        rows.append(" & ".join(cells) + r" \\")
    rows.append(r"\midrule")
gen = HERE / "generated"
gen.mkdir(exist_ok=True)
(gen / "tab_examples.tex").write_text(r"""\begin{table*}[t]
\caption{Top-10 recommendations for example users (""" + str(ex["pct"]) + r"""\% sample, test period; users picked by a fixed hash among those with at least one hit of the mix). Bold: really added after the cutoff.}
\label{tab:examples}
\centering
\scriptsize
\begin{tabular}{""" + "l" * len(METHODS) + r"""}
\toprule
""" + " & ".join(n for _, n in METHODS) + r""" \\
\midrule
""" + "\n".join(rows[:-1]) + r"""
\bottomrule
\end{tabular}
\end{table*}
""", encoding="utf-8")
print(f"wrote {gen / 'tab_examples.tex'}", flush=True)
