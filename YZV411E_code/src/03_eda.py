"""Step 3: exploratory analysis with Spark SQL. Writes CSV tables and figures to results/eda_<name>/.

Usage: python src/03_eda.py [--name interactions]
"""
import argparse
import json

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from common import RESULTS, get_spark, measure, pq

ap = argparse.ArgumentParser()
ap.add_argument("--name", default="interactions")
args = ap.parse_args()
out = RESULTS / f"eda_{args.name}"
out.mkdir(exist_ok=True)

spark = get_spark("eda")
spark.read.parquet(pq(args.name)).createOrReplaceTempView("x")
sql = spark.sql

with measure("eda", dataset=args.name):
    overall = sql("""
        SELECT count(*) n, count(DISTINCT user_id) users, count(DISTINCT book_id) books,
               avg(CAST(is_read AS INT)) read_rate,
               avg(CAST(rating > 0 AS INT)) rated_rate,
               avg(CAST(is_reviewed AS INT)) review_rate,
               avg(CASE WHEN rating > 0 THEN rating END) avg_rating,
               string(min(date_added)) first_added, string(max(date_added)) last_added
        FROM x""").toPandas()
    per_month = sql("""
        SELECT date_format(date_added, 'yyyy-MM') month, count(*) adds,
               avg(CAST(is_read AS INT)) read_rate
        FROM x WHERE year >= 2007 GROUP BY 1 ORDER BY 1""").toPandas()
    per_year = sql("SELECT year, count(*) n FROM x GROUP BY year ORDER BY year").toPandas()
    ratings = sql("SELECT rating, count(*) n FROM x GROUP BY rating ORDER BY rating").toPandas()
    # Long tail: interactions per user / per book, and the share of the top 1% / 10%.
    tails = {}
    for ent in ("user_id", "book_id"):
        c = sql(f"SELECT {ent}, count(*) n FROM x GROUP BY {ent}")
        c.createOrReplaceTempView("c")
        q = sql("""SELECT percentile_approx(n, array(0.5, 0.9, 0.99)) q, max(n) mx, sum(n) total,
                          count(*) cnt FROM c""").first()
        top = sql("""SELECT pct, sum(n) s FROM (
                       SELECT n, percent_rank() OVER (ORDER BY n DESC) pr FROM c) t
                     LATERAL VIEW explode(array(0.01, 0.10)) e AS pct
                     WHERE pr < pct GROUP BY pct""").collect()
        tails[ent] = {"median": q.q[0], "p90": q.q[1], "p99": q.q[2], "max": q.mx, "count": q.cnt,
                      **{f"top{int(r.pct*100)}pct_share": round(r.s / q.total, 3) for r in top}}
        hist = sql("SELECT n, count(*) k FROM c GROUP BY n ORDER BY n").toPandas()
        hist.to_csv(out / f"activity_hist_{ent}.csv", index=False)

overall.to_csv(out / "overall.csv", index=False)
per_month.to_csv(out / "per_month.csv", index=False)
per_year.to_csv(out / "per_year.csv", index=False)
ratings.to_csv(out / "ratings.csv", index=False)
(out / "long_tail.json").write_text(json.dumps(tails, indent=2, default=str))
print(overall.T.to_string())
print(json.dumps(tails, indent=2, default=str))

# Figure 1: shelf additions per month. Figure 2: activity distributions (log-log).
fig, ax = plt.subplots(figsize=(3.5, 2.2))
import pandas as pd
ax.plot(pd.to_datetime(per_month["month"]), per_month["adds"] / 1e6, lw=1)
ax.set_ylabel("Shelf additions (M)")
ax.set_xlabel("Month added")
fig.tight_layout()
fig.savefig(out / "fig_adds_per_month.pdf")

fig, ax = plt.subplots(figsize=(3.5, 2.2))
for ent, label in (("user_id", "users"), ("book_id", "books")):
    import pandas as pd
    h = pd.read_csv(out / f"activity_hist_{ent}.csv")
    ax.loglog(h["n"], h["k"], ".", ms=2, label=label)
ax.set_xlabel("Interactions per entity")
ax.set_ylabel("Count")
ax.legend(frameon=False)
fig.tight_layout()
fig.savefig(out / "fig_long_tail.pdf")
spark.stop()
