"""Draw the paper's Linux throughput figure."""

import csv
import os
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import patheffects


PROJECT = Path(__file__).resolve().parent
RESULTS = PROJECT.parents[1] / "results"
THROUGHPUT = RESULTS / "linux-throughput-patterns-50m-pass1" / "throughput-matrix.csv"


def read_rows(path):
    with path.open(newline="", encoding="utf-8") as source:
        return list(csv.DictReader(source))


def save(fig, name):
    folder = PROJECT / "figures"
    folder.mkdir(exist_ok=True)
    for extension in ("pdf", "svg"):
        fig.savefig(folder / f"{name}.{extension}")
    plt.close(fig)


def throughput():
    methods = {"store": ("Store only", "#AFBBBD"), "muhash": ("MuHash", "#222B2D"),
               "page-merge": ("QuHash", "#A85828"), "dense-32-leaf-cache": ("Dense Merkle", "#687DA5")}
    rows = [row for row in read_rows(THROUGHPUT) if row["dataset"] == "uniform"
            and row["pass"] == "1" and row["scheme"] in methods]
    rates = {row["scheme"]: float(row["drained_per_s"]) for row in rows}
    peaks = {float(row["busiest_second"]) for row in rows}
    if (len(rows) != len(methods) or rates.keys() != methods.keys() or len(peaks) != 1
            or any(int(row["mutations"]) != 7_943_840 for row in rows)):
        raise ValueError("Mismatched uniform-workload observations")
    peak = peaks.pop()
    fig, ax = plt.subplots(figsize=(5.6, 1.95))
    fig.subplots_adjust(left=0.20, right=0.99, top=0.85, bottom=0.28)
    for y, (scheme, (label, color)) in enumerate(methods.items()):
        rate = rates[scheme]
        ax.barh(label, rate, height=0.55, color=color, zorder=2)
        ax.annotate(f"{rate / 1000:.1f}k", (rate, y), xytext=(4, 0),
                    textcoords="offset points", va="center", fontsize=9)
    ax.set_xlim(0, 300_000)
    ax.set_ylim(len(methods) - 0.5, -0.5)
    ax.tick_params(axis="y", length=0, pad=5)
    ticks = range(0, 300_000, 50_000)
    ax.set_xticks(ticks, ["0" if t == 0 else f"{t // 1000}k" for t in ticks])
    ax.set_xlabel("UTXO changes per second")
    ax.grid(axis="x", color="#D6DCDA", linewidth=0.55)
    ax.set_axisbelow(True)
    ax.spines[["left", "right", "top"]].set_visible(False)
    ax.spines["bottom"].set(color="#667473", linewidth=0.65)
    reference = ax.axvline(peak, color="#455254", lw=0.9, linestyle=(0, (3, 2)), zorder=3)
    reference.set_path_effects([patheffects.withStroke(linewidth=2.1, foreground="white")])
    ax.annotate(f"Peak arrivals ({peak / 1000:.1f}k/s)", xy=(peak, 1), xycoords=("data", "axes fraction"),
                xytext=(0, 4), textcoords="offset points", fontsize=8.5)
    save(fig, "uniform-throughput")


if __name__ == "__main__":
    os.environ.setdefault("SOURCE_DATE_EPOCH", "0")
    plt.rcParams.update({
        "font.family": "serif", "font.serif": ["STIXGeneral", "DejaVu Serif"],
        "font.size": 9.5, "axes.linewidth": 0.7, "axes.spines.top": False,
        "axes.spines.right": False, "axes.labelpad": 3, "xtick.major.size": 3,
        "ytick.major.size": 3, "xtick.major.width": 0.6, "ytick.major.width": 0.6,
        "pdf.fonttype": 42, "svg.fonttype": "none", "svg.hashsalt": "quhash-paper",
    })
    with plt.rc_context({"font.family": "DejaVu Sans", "text.color": "#243132",
                         "axes.labelcolor": "#243132", "xtick.color": "#455254", "ytick.color": "#455254"}):
        throughput()
