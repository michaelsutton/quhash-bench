"""Plot sustained storage-backed replay rates from the raw, verified I/O cases."""

import argparse
import csv
import hashlib
import json
import math
from collections import defaultdict, deque
from pathlib import Path

from run_storage_io import TRACE, jsonfile


SCHEMES = {"page-merge-disk": "QuHash", "page-merge": "QuHash (vanilla)",
           "page-merge-reuse75": "QuHash (reuse 75%)", "page-merge-adaptive": "QuHash (1.5N)",
           "page-merge-adaptive-reuse75": "QuHash (1.5N + reuse)",
           "dense-32-leaf-cache": "Dense Merkle", "muhash": "MuHash", "store": "UTXO store only"}
PRESETS = ("default", "lowio")
SECOND = 1_000_000_000


def require(condition, message):
    if not condition:
        raise ValueError(message)


def busiest_window(arrivals, seconds):
    # For (end - span, end] inside the recorded trace, a maximum occurs either
    # at the first eligible window or when a transition releases its batch.
    span = seconds * SECOND
    active, window_total = deque(), 0
    peak_count, peak_end = -1, None
    for end in sorted(set(arrivals) | {span}):
        mutations = arrivals.get(end, 0)
        active.append((end, mutations))
        window_total += mutations
        while active and active[0][0] <= end - span:
            window_total -= active.popleft()[1]
        if end >= span and window_total > peak_count:
            peak_count, peak_end = window_total, end
    return peak_count / seconds, peak_end / SECOND


def trace_rates(trace_path, manifest):
    data = trace_path.read_bytes()
    require(hashlib.sha256(data).hexdigest() == manifest["trace_sha256"],
            "trace SHA-256 differs from the bench manifest")
    counts = []
    for transition in json.loads(data)["transitions"]:
        groups = transition["groups"]
        counts.append((transition["elapsed_ns"], sum(g["adds"] for g in groups),
                       sum(g["removes"] for g in groups)))
    elapsed, total_adds, total_removes = map(sum, zip(*counts))
    require(elapsed >= 10 * SECOND and all(t >= 0 for t, _, _ in counts),
            "expected a trace at least 10 simulated seconds long")

    end = 0
    arrivals = defaultdict(int)
    for dt, adds, removes in counts:
        end += dt
        arrivals[end] += adds + removes
    peak1, end1 = busiest_window(arrivals, 1)
    peak10, end10 = busiest_window(arrivals, 10)

    cfg = manifest["settings"]
    replay = (counts[i % len(counts)] for i in range(cfg["warmup"], cfg["warmup"] + cfg["transitions"]))
    replay_ns, replay_adds, replay_removes = map(sum, zip(*replay))
    return {
        "trace_mean_per_s": (total_adds + total_removes) * SECOND / elapsed,
        "trace_peak_1s_per_s": peak1,
        "trace_peak_1s_window_end_s": end1,
        "trace_peak_10s_per_s": peak10,
        "trace_peak_10s_window_end_s": end10,
        "measured_simulated_s": replay_ns / SECOND,
        "measured_trace_per_s": (replay_adds + replay_removes) * SECOND / replay_ns,
    }, (replay_ns, replay_adds, replay_removes)


def read_cases(folder, matrix, manifest, expected, reference):
    summary = jsonfile(folder / "summary.json")
    verified = {case["id"]: case for case in summary["cases"]}
    rows = []
    for case_order, cell in enumerate(manifest["cases"], 1):
        identity = cell["id"]
        raw = jsonfile(folder / identity / "case.json")
        logical = raw["logical"]
        require(raw["schema_version"] == 1 and all(raw["config"][k] == v
                for k, v in {**manifest["settings"], "scheme": cell["scheme"],
                             "preset": cell["preset"]}.items()), f"{identity}: inconsistent config")
        observe = (logical["simulated_ns"], logical["adds"], logical["removes"])
        require(observe == expected, f"{identity}: replay differs from trace")
        mutations = logical["adds"] + logical["removes"]
        require(verified[identity]["mutations"] == mutations and
                all(summary["workload"][k] == raw[k] for k in ("warmup_live", "final_live", "state_fingerprint", "workload_fingerprint")) and
                summary["roots"][cell["scheme"]] == [raw["warmup_root"], raw["final_root"]],
                f"{identity}: raw case differs from verified artifact")
        start = raw["before"]["elapsed_ns"]
        foreground = raw["replay_end"]["elapsed_ns"] - start
        total = raw["drain_end"]["elapsed_ns"] - start
        require(0 < foreground <= total, f"{identity}: invalid monotonic boundaries")
        for phase, elapsed in (("foreground", foreground), ("through_final_drain", total)):
            rate = mutations * SECOND / elapsed
            rows.append({
                "matrix": matrix, "archive": folder.name, "case_order": case_order,
                "run": identity, "repeat": cell["repeat"], "scheme": cell["scheme"],
                "preset": cell["preset"], "phase": phase, "mutations": mutations,
                "elapsed_ns": elapsed, "updates_per_s": rate, **reference,
                "times_trace_mean": rate / reference["trace_mean_per_s"],
                "times_trace_peak_1s": rate / reference["trace_peak_1s_per_s"],
                "times_trace_peak_10s": rate / reference["trace_peak_10s_per_s"],
            })
    require(len(rows) == 2 * len(verified), "manifest and verified case counts differ")
    return rows, summary["workload"], summary["roots"]


def draw(folder, manifest, host, rows, ref):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.lines import Line2D
    from matplotlib.ticker import FixedLocator, FuncFormatter, NullFormatter

    groups = defaultdict(list)
    for row in rows:
        groups[row["preset"], row["scheme"], row["phase"]].append(row)
    presets = [p for p in PRESETS if any(row["preset"] == p for row in rows)]
    schemes = [s for s in SCHEMES if any(row["scheme"] == s for row in rows)]
    require(set(schemes) == {row["scheme"] for row in rows}, "missing scheme label")
    repeats = {len(items) for items in groups.values()}
    require(len(repeats) == 1, "unbalanced case repeats")
    repeated = next(iter(repeats))
    mean = ref["trace_mean_per_s"]
    peak = ref["trace_peak_1s_per_s"]
    observed = [r["updates_per_s"] for r in rows]
    xmin = 2 ** math.floor(math.log2(min(mean, min(observed))) - .16)
    xmax = 2 ** math.ceil(math.log2(max(peak, max(observed))) + .12)
    x_ticks = [10**3 * 2**i for i in range(-12, 20) if xmin <= 10**3 * 2**i <= xmax]
    text_color, light, blue, teal = "#182a3c", "#dce3e9", "#175e89", "#317469"
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "pdf.fonttype": 42,
                         "text.color": text_color, "axes.labelcolor": text_color,
                         "xtick.color": "#475966", "ytick.color": text_color})
    expanded = len(schemes) > 3 or any(s not in ("page-merge-disk", "muhash", "store") for s in schemes)
    fig = plt.figure(figsize=(11.7 if expanded else 10.4,
                              5.6 + .47 * max(0, len(schemes) * len(presets) - 6)))
    ax = fig.add_axes([.255 if expanded else .195, .235, .49 if expanded else .535, .54])
    fig.text(.036, .935, "Storage-backed UTXO update throughput", fontsize=21.5, weight="bold")
    cfg = manifest["settings"]
    fig.text(.037, .877, f"{host}   ·   {cfg['initial']:,} initial UTXOs   ·   "
             f"{cfg['transitions']:,} measured transitions   ·   {cfg['workers']} Rayon workers", fontsize=10.8)
    if repeated > 1:
        fig.text(.037, .839, f"Each pair marks one of {repeated} independent replays per configuration.", fontsize=9)
    ax.set_xscale("log", base=2)
    ax.set_xlim(xmin, xmax)
    ax.xaxis.set_major_locator(FixedLocator(x_ticks))
    ax.xaxis.set_major_formatter(FuncFormatter(lambda x, _: f"{x/1000:g}k" if x >= 1000 else f"{x:g}"))
    ax.xaxis.set_minor_formatter(NullFormatter())
    ax.set_axisbelow(True)
    ax.grid(axis="x", color=light, linewidth=.65)
    ax.axvline(mean, color=teal, linewidth=1.15, linestyle=(0, (5, 2)), zorder=1)
    ax.axvline(peak, color=teal, linewidth=1.05, linestyle=(0, (1, 2)), zorder=1)
    for side in ("left", "right", "top"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(light)
    ax.tick_params(axis="x", length=3.0)
    ax.tick_params(axis="y", length=0, pad=9)
    ax.set_xlabel("Accepted UTXO creations and spends per wall-clock second  (log scale)", labelpad=8)
    positions, labels, y = [], [], 0
    y_axis = ax.get_yaxis_transform()
    for preset in presets:
        ax.text(-.435 if expanded else -.290, y, preset, transform=y_axis, ha="left", va="center",
                fontsize=10, fontweight="bold", color="#465967")
        for scheme in schemes:
            drained = []
            for j, (fg, end) in enumerate(zip(groups[preset, scheme, "foreground"],
                                               groups[preset, scheme, "through_final_drain"], strict=True)):
                require((fg["matrix"], fg["run"]) == (end["matrix"], end["run"]), "unpaired replay phases")
                row_y = y if repeated == 1 else y + .40 * (j / (repeated - 1) - .5)
                rates = [end["updates_per_s"], fg["updates_per_s"]]
                ax.plot(rates, [row_y, row_y], color=blue, linewidth=1.4, zorder=2)
                ax.plot(rates[1], row_y, "o", mfc="white", mec=blue, mew=1.25, ms=7.8, zorder=3)
                ax.plot(rates[0], row_y, "o", color=blue, ms=5.4, zorder=4)
                drained.append(rates[0])
            minimum, maximum = min(drained), max(drained)
            rate_label = f"{minimum:,.0f}/s" if repeated == 1 else f"{minimum/1000:.1f}–{maximum/1000:.1f}k/s"
            ax.text(1.03, y, rate_label, transform=y_axis, va="center",
                    fontsize=10.3, fontweight="bold")
            ax.text(1.28, y, f"{minimum/peak:,.1f}×", transform=y_axis, va="center",
                    color=teal, fontsize=10.3, fontweight="bold")
            positions.append(y)
            labels.append(SCHEMES[scheme])
            y += 1
        if preset != presets[-1]:
            ax.axhline(y-.30, color=light, linewidth=.8)
            y += .42
    ax.set_ylim(y-.40, -.64)
    ax.set_yticks(positions, labels)
    ax.text(1.03, 1.05, "After drain" if repeated == 1 else "Drained min–max", transform=ax.transAxes, ha="left", fontsize=9,
            color="#526572")
    ax.text(1.28, 1.05, "÷ busiest 1 s" if repeated == 1 else "Min ÷ busiest 1 s", transform=ax.transAxes, ha="left", fontsize=9,
            color="#526572")
    handles = [Line2D([], [], marker="o", ls="none", mfc="white", mec=blue, ms=7),
               Line2D([], [], marker="o", ls="none", color=blue, ms=6),
               Line2D([], [], ls=(0,(5,2)), color=teal, lw=1.2),
               Line2D([], [], ls=(0,(1,2)), color=teal, lw=1.2)]
    labels = ["Foreground", "Including final drain", f"Trace mean  {mean:,.0f}/s",
              f"Busiest 1 s  {peak:,.0f}/s"]
    fig.legend(handles, labels, loc="upper left", bbox_to_anchor=(.029, .845 if repeated == 1 else .815),
               ncols=4, frameon=False, handlelength=1.75, handletextpad=.38, columnspacing=1.4,
               fontsize=9.0)
    fig.text(.037, .091, "Demand counts whole transition batches at their arrival times in the recorded "
             "10 BPS, 1 s-delay Simpa trace.", fontsize=9.0)
    fig.text(.037, .055, "The final drain flushes memtables and waits for compaction. Wall time includes "
             "trace generation, fingerprinting and counter probes.", fontsize=9.0, color="#526572")
    fig.savefig(folder / "throughput.pdf", metadata={"CreationDate": None})
    fig.savefig(folder / "throughput.png", dpi=185)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path, help="completed storage I/O artifact containing manifest.json and summary.json")
    parser.add_argument("--also", action="append", type=Path, default=[],
                        help="include an independent completed matrix from the same host and configuration")
    parser.add_argument("--trace", type=Path, default=TRACE)
    parser.add_argument("--host", help="host label on figure, e.g. 'Windows · Intel Core i7-13650HX'")
    parser.add_argument("--out", type=Path, help="output directory (defaults to archive)")
    args = parser.parse_args()
    manifest = jsonfile(args.archive / "manifest.json")
    reference, counts = trace_rates(args.trace, manifest)
    rows, identity, roots = read_cases(args.archive, 1, manifest, counts, reference)
    run_starts = {manifest["created_utc"]}
    for index, folder in enumerate(args.also, 2):
        candidate = jsonfile(folder / "manifest.json")
        for field in ("host", "platform", "device", "device_source", "device_scope", "kaspa_revision",
                      "executable_sha256", "settings", "trace_sha256"):
            require(manifest[field] == candidate[field], f"{folder}: different {field}")
        require(candidate["created_utc"] not in run_starts, f"{folder}: duplicate matrix")
        run_starts.add(candidate["created_utc"])
        case_types = {(c["preset"], c["scheme"]) for c in manifest["cases"]}
        require(case_types == {(c["preset"], c["scheme"]) for c in candidate["cases"]},
                f"{folder}: different scheme/preset matrix")
        extra, other_identity, other_roots = read_cases(folder, index, candidate, counts, reference)
        require(other_identity == identity and other_roots == roots, f"{folder}: workload, state or roots differ")
        rows.extend(extra)
    out = args.out or args.archive
    out.mkdir(parents=True, exist_ok=True)
    with (out / "throughput.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    host = args.host or f"{manifest['platform'].split('-')[0]} · {manifest['host']}"
    draw(out, manifest, host, rows, reference)
    print(f"Verified {len(rows)//2} replays; wrote throughput.csv, throughput.png and throughput.pdf to {out}")


if __name__ == "__main__":
    main()
