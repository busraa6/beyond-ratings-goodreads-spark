"""EDA figures, shared by src/03b_eda_report.py (full size, with titles) and report/make_assets.py
(one IEEE column, no titles: the caption carries them).

Design rules: one y-axis per panel, left-aligned title that states the finding plus a small grey subtitle,
hairline horizontal grid, no box, key values written on the plot, one blue for single series, warm grey for
"no value", a shaded band for the test period.
"""
import json

import matplotlib
matplotlib.use("Agg")
import matplotlib.dates as md
import matplotlib.pyplot as plt
import matplotlib.ticker as mt
import pandas as pd

BLUE, BLUE_LIGHT, ORANGE = "#2a78d6", "#dbe8f8", "#eb6834"
GREY, BAND = "#b9b7af", "#f0efea"
INK, INK2, INK3, GRID = "#1d1d1b", "#5b5a56", "#8c8a84", "#e6e5e0"
CUTOFF, END = pd.Timestamp("2017-09-01"), pd.Timestamp("2017-11-01")
FONT = ["Avenir Next", "Helvetica Neue", "Helvetica", "DejaVu Sans"]


def style(base=8):
    plt.rcParams.update({
        "font.family": "sans-serif", "font.sans-serif": FONT, "font.size": base,
        "axes.labelsize": base, "xtick.labelsize": base - 0.5, "ytick.labelsize": base - 0.5,
        "text.color": INK, "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
        "axes.spines.top": False, "axes.spines.right": False, "axes.spines.left": False,
        "axes.edgecolor": INK3, "axes.linewidth": 0.6, "xtick.major.width": 0.6, "xtick.major.size": 3,
        "ytick.major.size": 0, "ytick.major.pad": 2,
        "axes.grid": True, "axes.grid.axis": "y", "grid.color": GRID, "grid.linewidth": 0.6,
        "axes.axisbelow": True, "legend.frameon": False, "pdf.fonttype": 42, "savefig.dpi": 220,
    })


def _save(fig, path):
    fig.savefig(path, bbox_inches="tight", pad_inches=0.04, facecolor="white")
    plt.close(fig)


def _title(fig, ax, title, subtitle, base, top, lift=0.0):
    """Left-aligned finding + grey subtitle above the plot area (top = figure y of the plot top)."""
    x = ax.get_position().x0
    top += lift
    fig.text(x, top + 0.085, title, ha="left", va="bottom", fontsize=base + 2.5, fontweight="demibold", color=INK)
    fig.text(x, top + 0.075, subtitle, ha="left", va="top", fontsize=base, color=INK2)


def _panel_label(ax, text, base):
    ax.text(0, 1.03, text, transform=ax.transAxes, ha="left", va="bottom", fontsize=base, color=INK,
            fontweight="demibold")


def _dot(ax, x, y):
    ax.plot([x], [y], "o", ms=3, color=BLUE, mec="white", mew=0.8, zorder=4)


def _months(per_month):
    pm = per_month.copy()
    pm["month"] = pd.to_datetime(pm["month"])
    # the data ends on 5 Nov 2017: the last month is partial and would look like a collapse
    # Jan 2007 has only a few hundred rows (noisy shares), so the series starts in Feb 2007
    return pm[(pm["month"] >= "2007-02-01") & (pm["month"] < "2017-11-01")]


def fig_adds(per_month, path, width=6.4, height=3.6, base=8, titles=True):
    """Two panels on one time axis: additions per month (top) and the share marked as read (bottom)."""
    style(base)
    pm = _months(per_month)
    fig, (a1, a2) = plt.subplots(2, 1, figsize=(width, height), sharex=True,
                                 gridspec_kw={"height_ratios": [1.7, 1], "hspace": 0.38})
    x, adds, read = pm["month"], pm["adds"] / 1e6, 100 * pm["read_rate"]
    for a in (a1, a2):
        a.axvspan(CUTOFF, END, color=BAND, lw=0, zorder=0)
    a1.fill_between(x, adds, color=BLUE_LIGHT, lw=0)
    a1.plot(x, adds, color=BLUE, lw=1.2)
    a1.set_ylim(0, 5.8)
    a1.yaxis.set_major_locator(mt.MultipleLocator(1 if titles else 2))
    a1.yaxis.set_major_formatter(mt.FuncFormatter(lambda v, _: f"{v:.0f}M"))
    a2.plot(x, read, color=BLUE, lw=1.2)
    a2.set_ylim(0, 100)
    a2.yaxis.set_major_locator(mt.MultipleLocator(50))
    a2.yaxis.set_major_formatter(mt.FuncFormatter(lambda v, _: f"{v:.0f}%"))
    _panel_label(a1, "New shelf additions per month", base)
    _panel_label(a2, "Share marked as read", base)

    # key values written on the plot
    peak = pm.loc[pm["adds"].idxmax()]
    _dot(a1, peak["month"], peak["adds"] / 1e6)
    a1.annotate(f"{peak['adds'] / 1e6:.1f}M in {peak['month']:%b %Y}", xy=(peak["month"], peak["adds"] / 1e6),
                xytext=(-7, 0), textcoords="offset points", ha="right", va="center", fontsize=base - 0.5, color=INK2)
    a1.text(CUTOFF + (END - CUTOFF) / 2, 5.7, "test", ha="center", va="top", fontsize=base - 1.5, color=INK3)
    first, last = pm.iloc[0], pm.iloc[-1]
    for row, off, ha, va in ((first, (2, -5), "left", "top"), (last, (-6, 4), "right", "bottom")):
        _dot(a2, row["month"], 100 * row["read_rate"])
        a2.annotate(f"{100 * row['read_rate']:.0f}%", xy=(row["month"], 100 * row["read_rate"]), xytext=off,
                    textcoords="offset points", ha=ha, va=va, fontsize=base - 0.5, color=INK2)

    a2.xaxis.set_major_locator(md.YearLocator(1 if titles else 2))
    a2.xaxis.set_major_formatter(md.DateFormatter("%Y"))
    a2.set_xlim(pd.Timestamp("2007-01-01"), END)
    a1.tick_params(axis="x", length=0)
    if titles:
        fig.subplots_adjust(top=0.78)
        _title(fig, a1, "Shelf additions grew to about 3M a month, but fewer of them are read",
               "Goodreads, Feb 2007 to Oct 2017 (Nov 2017 is partial and left out). Shaded: test period.", base, 0.78,
               lift=0.06)
    _save(fig, path)


def _concentration(hist):
    """From (n interactions, k entities) to: share of entities (most active first) vs share of interactions."""
    h = hist.sort_values("n", ascending=False)
    ents = h["k"].cumsum() / h["k"].sum()
    inter = (h["n"] * h["k"]).cumsum() / (h["n"] * h["k"]).sum()
    return 100 * ents.to_numpy(), 100 * inter.to_numpy()


def fig_concentration(hist_users, hist_books, long_tail, path, width=5.2, height=3.4, base=8, titles=True):
    """Share of all interactions held by the most active x% of books / users (log x)."""
    style(base)
    fig, ax = plt.subplots(figsize=(width, height))
    ax.grid(True, axis="both")
    ax.axvline(1, color=INK3, lw=0.6, zorder=1)
    for hist, color, name, key, off in ((hist_books, BLUE, "Books", "book_id", (-7, 5)),
                                        (hist_users, ORANGE, "Users", "user_id", (7, -5))):
        x, y = _concentration(hist)
        ax.plot(x, y, color=color, lw=1.6, label=name, zorder=3)
        share = 100 * long_tail[key]["top1pct_share"]
        ax.plot([1], [share], "o", ms=5, color=color, mec="white", mew=1.2, zorder=4)
        ax.annotate(f"top 1% of {name.lower()}:\n{share:.0f}% of all interactions", xy=(1, share), xytext=off,
                    textcoords="offset points", ha="right" if off[0] < 0 else "left",
                    va="bottom" if off[1] > 0 else "top", fontsize=base - 0.5, color=INK)
    ax.set_xscale("log")
    ax.set_xlim(0.01, 100)
    ax.set_ylim(0, 100)
    ax.xaxis.set_major_formatter(mt.FuncFormatter(lambda v, _: f"top {v:g}%"))
    ax.yaxis.set_major_formatter(mt.FuncFormatter(lambda v, _: f"{v:.0f}%"))
    ax.set_xlabel("Most active books / users (log scale)")
    ax.legend(loc="upper left", handlelength=1.6)
    if titles:
        fig.subplots_adjust(top=0.82)
        _title(fig, ax, "A few books get most of the activity",
               "Share of all 228.6M interactions held by the most active books and users", base, 0.82)
    _save(fig, path)


def fig_ratings(ratings, path, width=5.2, height=3.0, base=8, titles=True):
    style(base)
    r = ratings.sort_values("rating")
    labels = ["No rating" if v == 0 else f"{int(v)} star" + ("s" if v > 1 else "") for v in r["rating"]]
    colors = [GREY if v == 0 else BLUE for v in r["rating"]]
    total = r["n"].sum()
    fig, ax = plt.subplots(figsize=(width, height))
    bars = ax.bar(labels, r["n"] / 1e6, color=colors, width=0.68)
    for b, n in zip(bars, r["n"]):
        ax.text(b.get_x() + b.get_width() / 2, b.get_height() + 2, f"{100 * n / total:.0f}%",
                ha="center", va="bottom", color=INK, fontsize=base, fontweight="demibold")
    ax.yaxis.set_major_formatter(mt.FuncFormatter(lambda v, _: f"{v:.0f}M"))
    ax.set_ylim(0, 140)
    ax.tick_params(axis="x", length=0)
    if titles:
        fig.subplots_adjust(top=0.80)
        _title(fig, ax, "More than half of the shelf additions have no rating",
               "Interactions by rating, with the share of all 228.6M interactions", base, 0.80)
    _save(fig, path)


def fig_season(per_month, path, width=6.4, height=3.3, base=8, titles=True):
    """Heatmap year x month of shelf additions (one sequential blue): the January peak since 2013."""
    style(base)
    pm = _months(per_month)
    pm = pm[pm["month"] >= "2010-01-01"]
    grid = (pm.assign(y=pm["month"].dt.year, m=pm["month"].dt.month)
              .pivot(index="y", columns="m", values="adds") / 1e6)
    fig, ax = plt.subplots(figsize=(width, height))
    ax.grid(False)
    cmap = matplotlib.colors.LinearSegmentedColormap.from_list("blues", ["#f1f6fd", "#9cc2ef", BLUE, "#123f78"])
    im = ax.imshow(grid.to_numpy(), cmap=cmap, aspect="auto", vmin=0, vmax=5)
    ax.set_xticks([v - 0.5 for v in range(1, 12)], minor=True)
    ax.set_yticks([v - 0.5 for v in range(1, len(grid))], minor=True)
    ax.grid(True, which="minor", color="white", linewidth=2.5)
    ax.tick_params(which="both", length=0)
    for sp in ax.spines.values():
        sp.set_visible(False)
    ax.set_xticks(range(12))
    ax.set_xticklabels(["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"])
    ax.xaxis.tick_top()
    ax.set_yticks(range(len(grid)))
    ax.set_yticklabels(grid.index)
    for i in range(grid.shape[0]):
        for j in range(grid.shape[1]):
            v = grid.iat[i, j]
            if pd.notna(v):
                ax.text(j, i, f"{v:.1f}", ha="center", va="center", fontsize=base - 1,
                        color="white" if v > 2.6 else INK)
    cb = fig.colorbar(im, ax=ax, fraction=0.025, pad=0.015, ticks=[0, 1, 2, 3, 4, 5])
    cb.outline.set_visible(False)
    cb.ax.tick_params(length=0, labelsize=base - 1)
    cb.ax.set_yticklabels([f"{t}M" for t in range(6)])
    if titles:
        fig.subplots_adjust(top=0.74)
        _title(fig, ax, "Since 2013, January is the busiest month of every year",
               "Shelf additions per month, in millions (the data ends in early Nov 2017)", base, 0.80)
    _save(fig, path)


def all_eda(d):
    """Redraws the EDA figures in results/eda_interactions/ (PNG + PDF)."""
    pm = pd.read_csv(d / "per_month.csv")
    lt = json.loads((d / "long_tail.json").read_text())
    hu, hb = pd.read_csv(d / "activity_hist_user_id.csv"), pd.read_csv(d / "activity_hist_book_id.csv")
    rt = pd.read_csv(d / "ratings.csv")
    for ext in ("pdf", "png"):
        fig_adds(pm, d / f"fig1_adds_per_month.{ext}")
        fig_concentration(hu, hb, lt, d / f"fig2_long_tail.{ext}")
        fig_ratings(rt, d / f"fig3_ratings.{ext}")
        fig_season(pm, d / f"fig4_season.{ext}")
