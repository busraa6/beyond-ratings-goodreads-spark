"""Book -> series map for the series check (15_series.py), built once from the raw Goodreads metadata.

Streams goodreads_books.json.gz (2 GB) line by line and keeps only books that belong to a series. Book ids are
converted to our integer ids (row numbers of book_id_map.csv, as in the interactions). work_id groups the editions
of one book, so a series rule does not recommend another edition of a book the user already has.

The dataset's series ids do NOT link the volumes of a series: every series id we found covers one work only (all
editions of Harry Potter #1 share one id, #2 has another, and so on). So a series is keyed by its title (from
goodreads_book_series.json.gz) plus the book's first author, which links Harry Potter #1-7 by the same author but
keeps apart different series that happen to share a generic title.

Output: CSV (gzip) with columns book_id, work_id, series_id (our own id of the title + author key); one row per
(book, series).
Usage: python src/series_map.py [--raw <folder with the raw files>] [--out book_series.csv.gz]
"""
import argparse
import csv
import gzip
import json
import os
import re
from pathlib import Path

ap = argparse.ArgumentParser()
ap.add_argument("--raw", default=os.environ.get("GOODREADS_DATA", str(Path(__file__).resolve().parents[1] / "data")),
                help="folder with book_id_map.csv and goodreads_books.json.gz")
ap.add_argument("--out", default=str(Path(__file__).resolve().parent / "book_series.csv.gz"),
                help="default: next to this script, where 15_series.py looks for it")
args = ap.parse_args()
raw = Path(args.raw)

titles = {}
with gzip.open(raw / "goodreads_book_series.json.gz", "rt", encoding="utf-8") as f:
    for line in f:
        r = json.loads(line)
        titles[r["series_id"]] = " ".join(r["title"].lower().split())
key_id = {}

ours = {}
with open(raw / "book_id_map.csv") as f:
    for row in csv.DictReader(f):
        ours[row["book_id"]] = int(row["book_id_csv"])

series_re = re.compile(r'"series": \[([^\]]*)\]')
book_re = re.compile(r'"book_id": "(\d+)"')
work_re = re.compile(r'"work_id": "(\d*)"')
author_re = re.compile(r'"authors": \[\{"author_id": "(\d+)"')
books = rows = unmapped = 0
with gzip.open(raw / "goodreads_books.json.gz", "rt", encoding="utf-8") as f, \
        gzip.open(args.out, "wt", newline="") as out:
    w = csv.writer(out)
    w.writerow(["book_id", "work_id", "series_id"])
    for line in f:
        s = series_re.search(line)
        if not s or not s.group(1).strip():
            continue
        b = book_re.search(line).group(1)
        if b not in ours:
            unmapped += 1
            continue
        wk = work_re.search(line)
        work = int(wk.group(1)) if wk and wk.group(1) else -ours[b]     # no work id: the book is its own work
        books += 1
        au = author_re.search(line)
        keys = {(titles[sid], au.group(1) if au else "") for sid in re.findall(r'"(\d+)"', s.group(1))
                if titles.get(sid)}
        for key in keys:
            w.writerow([ours[b], work, key_id.setdefault(key, len(key_id))])
            rows += 1
print(f"{books} books in a series, {rows} rows, {len(key_id)} series (title + author), "
      f"{unmapped} not in book_id_map -> {args.out}", flush=True)
