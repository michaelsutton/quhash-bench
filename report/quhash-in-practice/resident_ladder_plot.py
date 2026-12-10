"""Plot repeated resident-update measurements in units of logical UTXO changes.

One run is one independent process per configuration. Each Criterion sample
records total elapsed and process CPU nanoseconds for its measured iterations.
Each iteration replays the same fixed number of creations plus spends.
"""

import argparse
import csv
from collections import defaultdict
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import MaxNLocator


PROJECT = Path(__file__).resolve().parent
RESULTS = PROJECT.parents[1] / "results" / "windows-resident-ladder"
SCHEMES = {
    "muhash": ("MuHash", "#222B2D", "o", "-", 4.2),
    "blake3-256": ("QH-BLAKE3 32", "#247569", "s", (0, (4, 2)), 6.2),
    "blake2b-256": ("QH-BLAKE2b 32", "#3F6597", "^", (0, (1.2, 1.8)), 3.7),
    "blake2b-384": ("QH-BLAKE2b 48", "#A85828", "D", (0, (6, 2, 1.2, 2)), 4.2),
}


def summarize(path):
    with path.open(encoding="utf-8-sig", newline="") as source:
        cells = defaultdict(dict)
        mutation_counts = set()
        for row in csv.DictReader(source):
            scheme = row["scheme"]
            run, workers, sample, iterations, mutations, wall, cpu = (
                int(row[key]) for key in ("run", "workers", "sample", "iterations",
                                         "mutations", "wall_ns", "cpu_ns")
            )
            if (scheme not in SCHEMES or min(iterations, mutations, workers, wall) <= 0
                    or cpu < 0 or min(sample, run) < 0):
                raise ValueError(f"Invalid observation in {path}: {row}")
            samples = cells[scheme, workers, run]
            if sample in samples:
                raise ValueError(f"Duplicated sample {sample} for {(scheme, workers, run)}")
            samples[sample] = (iterations * mutations, wall, cpu)
            mutation_counts.add(mutations)

    if len(mutation_counts) != 1:
        raise ValueError("Every configuration must run the same nonempty workload")
    workers = sorted({w for _, w, _ in cells})
    runs = sorted({run for _, _, run in cells})
    if len(runs) < 3:
        raise ValueError("At least three independent runs are required per point")
    expected_samples = next(iter(cells.values())).keys()
    if len(expected_samples) < 2:
        raise ValueError("Expected multiple measured samples per run")
    summary = []
    for scheme in SCHEMES:
        for w in workers:
            rates, elapsed, work = [], [], []
            for run in runs:
                samples = cells.get((scheme, w, run))
                if not samples or samples.keys() != expected_samples:
                    raise ValueError(f"Missing or unequal samples for {(scheme, w, run)}")
                changes, wall_ns, cpu_ns = map(sum, zip(*samples.values()))
                if cpu_ns == 0:
                    raise ValueError(f"No process CPU ticks measured for {(scheme, w, run)}")
                rates.append(1e9 * changes / wall_ns)
                elapsed.append(wall_ns / (1000 * changes))
                work.append(cpu_ns / (1000 * changes))
            summary.append({
                "scheme": scheme, "workers": w, "runs": len(runs),
                "samples_per_run": len(expected_samples), "mutations_per_iteration": next(iter(mutation_counts)),
                "changes_per_wall_second": median(rates), "min_changes_per_wall_second": min(rates),
                "max_changes_per_wall_second": max(rates),
                "elapsed_ms_per_1000_changes": median(elapsed),
                "cpu_ms_per_1000_changes": median(work), "min_cpu_ms_per_1000_changes": min(work),
                "max_cpu_ms_per_1000_changes": max(work),
            })
    return summary, workers


def plot(summary, workers, path):
    plt.rcParams.update({
        "font.size": 9, "font.family": "DejaVu Sans", "pdf.fonttype": 42,
        "axes.labelcolor": "#243132", "text.color": "#243132",
        "xtick.color": "#455254", "ytick.color": "#455254",
    })
    fig, axes = plt.subplots(1, 2, figsize=(6.4, 2.85), sharey=True)
    fig.subplots_adjust(left=0.105, right=0.99, bottom=0.18, top=0.77, wspace=0.18)
    axes[0].set_ylabel("Milliseconds per 1,000 UTXO changes", labelpad=11)
    panels = [
        ("elapsed_ms_per_1000_changes", "Elapsed time"),
        ("cpu_ms_per_1000_changes", "Total CPU work"),
    ]
    by_setting = {(row["scheme"], row["workers"]): row for row in summary}
    plot_marker_scale = 0.8
    for ax, (key, title) in zip(axes, panels):
        for scheme, (label, color, marker, line, size) in SCHEMES.items():
            values = [by_setting[scheme, w][key] for w in workers]
            ax.plot(workers, values, label=label, marker=marker, color=color,
                    linestyle=line, linewidth=1.15, markersize=size * plot_marker_scale, markeredgewidth=.9,
                    markerfacecolor="none" if marker in ("s", "D") else color)
        ax.set_xticks(workers)
        ax.set_xlabel("Workers", labelpad=3)
        ax.set_title(title, fontsize=10, pad=6)
        ax.grid(axis="y", color="#D6DCDA", linewidth=.55)
        ax.set_axisbelow(True)
        ax.spines[["left", "right", "top"]].set_visible(False)
        ax.spines["bottom"].set(color="#667473", linewidth=.65)
        ax.tick_params(axis="x", length=2.5)
        ax.tick_params(axis="y", length=0, pad=3)
    peak = max(row[key] for key, _ in panels for row in summary)
    axes[0].set_ylim(0, peak * 1.08)
    axes[0].yaxis.set_major_locator(MaxNLocator(nbins=6, steps=[1, 2, 5, 10]))
    elapsed_ax = axes[0]
    elapsed_ax.axhline(0.5, color="0.4", linestyle=(0, (3, 2)), linewidth=0.65, zorder=1)
    elapsed_ax.annotate("0.5", xy=(0, 0.5), xycoords=elapsed_ax.get_yaxis_transform(),
                        xytext=(-3, 0), textcoords="offset points", ha="right",
                        va="center", fontsize=8, color="0.4", annotation_clip=False)
    handles, names = axes[0].get_legend_handles_labels()
    fig.legend(handles, names, ncol=len(SCHEMES), frameon=False, loc="upper center",
               bbox_to_anchor=(0.52, 1), fontsize=8, columnspacing=1.15, handlelength=2,
               handletextpad=.5, markerscale=1 / plot_marker_scale)
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, metadata={"Title": "Resident UTXO commitment updates on Windows",
                                "CreationDate": None})
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=Path, default=RESULTS / "samples.csv")
    parser.add_argument("--summary", type=Path, default=PROJECT / "build/resident-summary.csv")
    parser.add_argument("--figure", type=Path, default=PROJECT / "figures/resident-cpu-ladder.pdf")
    args = parser.parse_args()
    summary, workers = summarize(args.samples)
    args.summary.parent.mkdir(parents=True, exist_ok=True)
    with args.summary.open("w", encoding="utf-8", newline="") as out:
        csv_out = csv.DictWriter(out, fieldnames=summary[0], lineterminator="\n")
        csv_out.writeheader()
        csv_out.writerows(summary)
    plot(summary, workers, args.figure)


if __name__ == "__main__":
    main()
