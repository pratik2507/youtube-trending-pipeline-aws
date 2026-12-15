"""Charts used in the README, drawn from reports/gold.   Run:  python scripts/figures.py"""
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
GOLD, OUT = ROOT / "reports" / "gold", ROOT / "reports" / "figures"
RUST, QUIET, INK, MUTED = "#b5482a", "#d9c9c0", "#1f1e1a", "#6b675f"
NAMES = {"IN": "India", "US": "United States", "GB": "United Kingdom", "CA": "Canada"}
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "text.color": INK, "xtick.color": MUTED, "ytick.color": INK,
                     "axes.edgecolor": "#cfcbc2", "axes.spines.top": False, "axes.spines.right": False, "axes.spines.left": False,
                     "ytick.left": False, "figure.dpi": 160})


def titled(ax, title, sub, y=1.05):
    ax.set_title(title, loc="left", fontsize=13, fontweight="bold", pad=28)
    ax.text(0, y, sub, transform=ax.transAxes, color=MUTED, fontsize=9.5)


def days_trending():
    d = pd.read_csv(GOLD / "region_summary.csv").sort_values("avg_days_trending")
    fig, ax = plt.subplots(figsize=(9, 3.2))
    ax.barh(d.region.map(NAMES), d.avg_days_trending, height=.6, color=[RUST if r == "GB" else QUIET for r in d.region])
    for i, (v, n) in enumerate(zip(d.avg_days_trending, d.videos)):
        ax.text(v + .15, i, f"{v} days  ({n:,} videos)", va="center", fontsize=9.5)
    ax.set_xlim(0, 15); ax.set_xticks([]); ax.spines["bottom"].set_visible(False)
    titled(ax, "A trending video stays listed six times longer in the UK than in India", "Average days on the trending list, 14 Nov 2017 to 14 Jun 2018", 1.06)
    fig.tight_layout(); fig.savefig(OUT / "days_trending.png", facecolor="white"); plt.close(fig)


def categories():
    d = pd.read_csv(GOLD / "category_by_month.csv").groupby(["region", "category"]).trending_slots.sum()
    share = (100 * d / d.groupby("region").transform("sum")).reset_index(name="share")
    fig, axes = plt.subplots(1, 4, figsize=(12, 3.6))
    for ax, r in zip(axes, NAMES):
        t = share[share.region == r].nlargest(5, "share")[::-1]
        ax.barh(t.category.str.replace("News & Politics", "News").str.replace("People & Blogs", "People").str.replace("Film & Animation", "Film").str.replace("Howto & Style", "How-to"),
                t.share, height=.62, color=[RUST if s == t.share.max() else QUIET for s in t.share])
        for i, v in enumerate(t.share):
            ax.text(v + .8, i, f"{v:.0f}%", va="center", fontsize=9)
        ax.set_xlim(0, 54); ax.set_xticks([]); ax.spines["bottom"].set_visible(False); ax.set_title(NAMES[r], loc="left", fontsize=10.5, color=MUTED)
    fig.suptitle("Entertainment leads everywhere except the UK, where music does", x=.012, ha="left", fontsize=13, fontweight="bold")
    fig.text(.012, .875, "Share of trending slots by category, five largest per country", color=MUTED, fontsize=9.5)
    fig.tight_layout(rect=(0, 0, 1, .9)); fig.savefig(OUT / "categories.png", facecolor="white"); plt.close(fig)


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    days_trending(); categories()
