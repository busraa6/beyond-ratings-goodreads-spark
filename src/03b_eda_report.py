"""Builds PNG/PDF figures and a readable EDA.md from the CSVs written by 03_eda.py (no Spark needed).

Usage: python src/03b_eda_report.py [--name interactions]
"""
import argparse
import json

import pandas as pd

from common import RESULTS
from eda_figures import all_eda

ap = argparse.ArgumentParser()
ap.add_argument("--name", default="interactions")
args = ap.parse_args()
d = RESULTS / f"eda_{args.name}"

overall = pd.read_csv(d / "overall.csv").iloc[0]
per_month = pd.read_csv(d / "per_month.csv")
per_month["month"] = pd.to_datetime(per_month["month"])
per_year = pd.read_csv(d / "per_year.csv")
ratings = pd.read_csv(d / "ratings.csv")
tails = json.loads((d / "long_tail.json").read_text())
CUTOFF = pd.Timestamp("2017-09-01")


# Figures: drawn by eda_figures.py (same style as the report figure).
all_eda(d)

valid = per_year[(per_year["year"] >= 2007) & (per_year["year"] <= 2017)]
odd = per_year[(per_year["year"] < 2007) | (per_year["year"] > 2017) | per_year["year"].isna()]
test_months = per_month[per_month["month"] >= CUTOFF]
pct = lambda x: f"{100 * x:.1f}%"

md = f"""# EDA: Goodreads interactions ({args.name})

## Overview
| | |
|---|---|
| Interactions (shelf additions) | {int(overall.n):,} |
| Users | {int(overall.users):,} |
| Books | {int(overall.books):,} |
| Marked as read | {pct(overall.read_rate)} |
| Rated (rating > 0) | {pct(overall.rated_rate)} |
| Reviewed | {pct(overall.review_rate)} |
| Mean rating of the rated books | {overall.avg_rating:.2f} |
| Last addition | {overall.last_added} |

## Additions over time
![](fig1_adds_per_month.png)

{int(valid.n.sum()):,} rows ({pct(valid.n.sum() / overall.n)}) were added in 2007-2017. The other {int(odd.n.sum()):,} rows have earlier
or invalid years ({int(odd[odd.year < 1990].n.sum()):,} of them before 1990); all rows are kept. The test period (from 1 September 2017)
has {int(test_months.adds.sum()):,} additions. The last month is partial because the data ends on 5 November 2017.

## Seasons
![](fig4_season.png)

Each cell is the number of additions in one month, in millions.

## Long tail
![](fig2_long_tail.png)

| Interactions per | User | Book |
|---|---|---|
| Median | {tails['user_id']['median']} | {tails['book_id']['median']} |
| 90th percentile | {tails['user_id']['p90']} | {tails['book_id']['p90']} |
| 99th percentile | {tails['user_id']['p99']} | {tails['book_id']['p99']} |
| Maximum | {tails['user_id']['max']:,} | {tails['book_id']['max']:,} |
| Share of the most active 1% | {pct(tails['user_id']['top1pct_share'])} | {pct(tails['book_id']['top1pct_share'])} |
| Share of the most active 10% | {pct(tails['user_id']['top10pct_share'])} | {pct(tails['book_id']['top10pct_share'])} |

## Ratings
![](fig3_ratings.png)

{pct(ratings.loc[ratings.rating == 0, 'n'].iloc[0] / overall.n)} of the interactions have no rating, so the models use implicit feedback.
"""
(d / "EDA.md").write_text(md, encoding="utf-8")
print(d / "EDA.md")
