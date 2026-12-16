"""Shared look for the presentation figures: one font, large dark text, a small fixed palette, simple shapes.

Segoe UI is used when the Windows fonts are reachable (WSL: /mnt/c/Windows/Fonts), otherwise DejaVu Sans.
"""
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

OUT = Path(__file__).resolve().parents[1] / "docs" / "figures"
OUT.mkdir(parents=True, exist_ok=True)

# palette: blue = our methods, orange = Spark built-in / ALS baselines, aqua = third series, slate = neutral
BLUE, BLUE_T, BLUE_D = "#257de0", "#e4effc", "#1859a8"
ORANGE, ORANGE_T = "#f47230", "#fde8dc"
AQUA, AQUA_T = "#00a383", "#daf4ec"
SLATE, SLATE_T = "#64748b", "#eef1f5"
INK, INK2 = "#0f172a", "#334155"
GRID = "#e2e8f0"

FONT = "DejaVu Sans"
for f in ("segoeui.ttf", "seguisb.ttf", "segoeuib.ttf", "seguisym.ttf"):
    p = Path("/mnt/c/Windows/Fonts") / f
    if p.exists():
        font_manager.fontManager.addfont(str(p))
        FONT = "Segoe UI"

plt.rcParams.update({
    "font.family": [FONT, "Segoe UI Symbol", "DejaVu Sans"], "font.size": 14, "text.color": INK, "axes.labelcolor": INK2, "axes.labelsize": 14,
    "xtick.color": INK2, "ytick.color": INK2, "xtick.labelsize": 13, "ytick.labelsize": 13,
    "axes.edgecolor": "#94a3b8", "axes.spines.top": False, "axes.spines.right": False,
    "axes.titlesize": 18, "axes.titleweight": "bold", "axes.titlelocation": "left", "axes.titlepad": 14,
    "axes.grid": False, "grid.color": GRID, "legend.frameon": False, "legend.fontsize": 13,
    "savefig.dpi": 200, "savefig.bbox": "tight", "savefig.pad_inches": 0.25, "savefig.facecolor": "white",
    "mathtext.fontset": "dejavusans"})


def save(fig, name):
    fig.savefig(OUT / name)
    plt.close(fig)
    print("wrote", OUT / name)


def headline(fig, title, sub=None, y=1.0):
    """Figure title (the finding) and an optional one-line subtitle, both left-aligned and dark."""
    fig.text(0.01, y, title, fontsize=20, fontweight="bold", color=INK, ha="left", va="bottom")
    if sub:
        fig.text(0.01, y - 0.012, sub, fontsize=14, color=INK2, ha="left", va="top")


def card(ax, x, y, w, h, text, fill=BLUE_T, color=INK, size=14, weight="normal", edge=None, r=0.12, lw=0,
         ha="center", pad=0.0):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle=f"round,pad=0,rounding_size={r}", facecolor=fill,
                                edgecolor=edge or fill, linewidth=lw))
    tx = x + w / 2 if ha == "center" else x + pad
    ax.text(tx, y + h / 2, text, ha=ha, va="center", fontsize=size, color=color, fontweight=weight,
            linespacing=1.3)


def arrow(ax, a, b, color=SLATE, lw=2.2, style="-|>", rad=0.0, ms=18, alpha=1.0, z=1):
    ax.add_patch(FancyArrowPatch(a, b, arrowstyle=style, mutation_scale=ms, color=color, linewidth=lw,
                                 connectionstyle=f"arc3,rad={rad}", alpha=alpha, zorder=z, shrinkA=0, shrinkB=0))


def canvas(w, h, xmax, ymax):
    fig = plt.figure(figsize=(w, h))
    ax = fig.add_axes([0, 0, 1, 1])
    ax.set_xlim(0, xmax)
    ax.set_ylim(0, ymax)
    ax.axis("off")
    return fig, ax
