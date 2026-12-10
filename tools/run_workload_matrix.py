"""Run and audit the sustained throughput panel across matched spend-selection datasets."""

import argparse
import csv
from collections import defaultdict
from pathlib import Path
import re
import shutil
import subprocess
import sys

from io_throughput import SCHEMES as SCHEME_LABELS
from io_throughput import read_cases, require, trace_rates
from run_storage_io import CURRENT_SUITE, PRESETS, REPO, ROOT_FAMILY, digest, jsonfile, save, verify


VERTICALS = {s: SCHEME_LABELS[s] for s in
             ("store", "muhash", "dense-32-leaf-cache", "page-merge", "page-merge-reuse75")}


def trace_inputs(items):
    traces = {}
    for item in items:
        name, sep, path = item.partition("=")
        if (not sep or not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", name)
                or name in traces):
            raise ValueError(f"expected a unique dataset name followed by =PATH: {item}")
        traces[name] = Path(path).resolve(strict=True)
    require(2 <= len(traces) <= 3, "supply two or three named traces")
    require(len({digest(path) for path in traces.values()}) == len(traces), "duplicate trace contents")
    return traces


def schedule(datasets, passes):
    blocks = []
    schemes = list(VERTICALS)
    for index, name in enumerate(datasets):
        # Rotate the first scheme between datasets. The next pass reverses the entire order.
        offset = index * len(schemes) // len(datasets)
        blocks.append((name, schemes[offset:] + schemes[:offset]))
    result = []
    for number in range(1, passes + 1):
        reverse = number % 2 == 0
        for name, order in (reversed(blocks) if reverse else blocks):
            result.append({"folder": f"r{number:02}-{name}", "pass": number, "dataset": name,
                           "schemes": order[::-1] if reverse else order})
    return result


def mature_warmup(initial, trace):
    rows = jsonfile(trace)["transitions"]
    per_cycle = sum(g["removes"] for t in rows for g in t["groups"])
    require(per_cycle > 0, "matrix needs a trace with spends")
    # Count spends, including spends of newly created coins. Stop at a full cycle.
    return len(rows) * ((initial + per_cycle - 1) // per_cycle)


def mechanism(raw):
    logical = raw["logical"]
    if raw["queue_len"] is None:
        return {}
    removed = logical["removes"]
    pops, rotated = logical["pops"], logical["rotated"]
    start, end = raw["warmup_queue_len"], raw["queue_len"]
    require(end == start + logical["adds"] + removed - pops + rotated,
            "queue length does not reconcile with creates, spends and head inspections")
    require(raw["min_queue_len"] <= min(start, end) <= max(start, end) <= raw["max_queue_len"],
            "invalid measured queue length range")
    budget = 6 * removed
    require(0 <= rotated <= pops <= budget, "invalid cleanup counters")
    result = dict(start_length=start, end_length=end, min_length=raw["min_queue_len"],
                  max_length=raw["max_queue_len"], length_delta=end-start,
                  start_length_per_live=start/raw["warmup_live"], end_length_per_live=end/raw["final_live"],
                  shrinking_transitions=raw["shrinking_transitions"],
                  gross_contraction_entries=raw["gross_contraction_entries"],
                  warmup_swept_seed=raw["warmup_swept_seed"], head_checks=pops,
                  checks_per_spend=pops/removed if removed else None,
                  discarded=pops-rotated, rotations=rotated)
    reuse = raw["reuse_stats"]
    if reuse is not None:
        refs = reuse["referenced_events"]
        require(0 <= refs <= rotated, "more referenced events than rotations")
        result.update(referenced_rotations=refs, referenced_fraction=refs/rotated if rotated else None,
                      literal_bytes=reuse["literal_bytes"], view_bytes=reuse["view_bytes"])
    return result


def collect(folder, plan):
    rows, rates = [], {}
    workloads, local_spends, queues = {}, {}, {}
    common, geometry = None, None
    for block in plan["schedule"]:
        name = block["dataset"]
        child = folder / block["folder"]
        host = jsonfile(child / "manifest.json")
        require(host["queue_hash_suite"] == CURRENT_SUITE, "wrong commitment hash suite")
        require([c["scheme"] for c in host["cases"]] == block["schemes"] and
                all(c["repeat"] == 1 and c["preset"] == plan["preset"] for c in host["cases"]),
                f"{child}: run order or preset changed")
        identity = {k: host[k] for k in ("host", "platform", "device", "device_scope", "settings",
                    "kaspa_revision", "queue_hash_suite", "source_sha256", "executable_sha256")}
        require(common is None or common == identity, f"{child}: different experiment settings, host or binary")
        common = identity
        require(all(host["settings"][k] == plan[k] for k in ("initial", "warmup", "transitions")),
                f"{child}: measured window differs from plan")
        require(host["trace_sha256"] == plan["traces"][name], f"{child}: measured a different trace")
        trace = folder / "traces" / f"{name}.json"
        reference, counts = trace_rates(trace, host)
        require(geometry is None or geometry == counts, f"{child}: measured demand differs across datasets")
        geometry = counts
        rates[name] = reference["trace_peak_1s_per_s"]
        verified = verify(child)
        throughput, work, roots = read_cases(child, block["pass"], host, counts, reference)
        require(workloads.setdefault(name, (work, roots)) == (work, roots),
                f"{child}: a repeated dataset changed workload, state or roots")
        metrics = {c["id"]: c for c in verified["cases"]}
        drained = {r["run"]: r for r in throughput if r["phase"] == "through_final_drain"}
        for fg in throughput:
            if fg["phase"] != "foreground":
                continue
            run = fg["run"]
            raw = jsonfile(child / run / "case.json")
            if raw["queue_len"] is not None and plan["require_seed_sweep"]:
                require(raw["warmup_swept_seed"] is True,
                        f"{child}/{run}: measured window began before the cleaner reached the last seed entry")
            total = drained[run]
            logical = raw["logical"]
            # The resolver reads the parent state for each spend whose creation was outside the transition.
            same_transition = logical["removes"] - logical["db_reads"]
            require(0 <= same_transition <= min(logical["removes"], logical["adds"]) and
                    local_spends.setdefault(name, same_transition) == same_transition,
                    f"{child}/{run}: inconsistent same-transition spend count")
            row = {"dataset": name, "pass": block["pass"], "scheme": fg["scheme"],
                   "mutations": fg["mutations"], "foreground_per_s": fg["updates_per_s"],
                   "same_transition_spends": same_transition, "net_utxo_mutations": fg["mutations"]-2*same_transition,
                   "drained_per_s": total["updates_per_s"], "drained_ms": total["elapsed_ns"]/1e6,
                   "busiest_second": rates[name], "drained_vs_peak": total["times_trace_peak_1s"],
                   "write_batch_bytes": logical["write_batch_bytes"],
                   "device_write_bytes": metrics[run]["phases"]["total"]["device"]["write_bytes"]}
            activity = mechanism(raw)
            if activity:
                family = ROOT_FAMILY.get(fg["scheme"], fg["scheme"])
                signature = tuple(activity[k] for k in ("start_length", "end_length", "min_length", "max_length",
                                  "shrinking_transitions", "gross_contraction_entries", "head_checks", "rotations"))
                require(queues.setdefault((name, family), signature) == signature,
                        f"{child}/{run}: repeats or physical storage changed logical queue activity")
            row.update(activity)
            rows.append(row)
    require(len({work["workload_fingerprint"] for work, _ in workloads.values()}) == len(workloads),
            "distinct datasets produced identical update streams")
    return rows


def report(folder, plan, rows, plot):
    fields = dict.fromkeys(k for row in rows for k in row)
    with (folder / "throughput-matrix.csv").open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    datasets = list(plan["traces"])
    groups = defaultdict(list)
    for row in rows:
        groups[row["scheme"], row["dataset"]].append(row["drained_per_s"])
    table = ["| Implementation | " + " | ".join(datasets) + " |", "|---|" + "---:|" * len(datasets)]
    # The archived plan also identifies the schemes in historical panels.
    schemes = plan["schedule"][0]["schemes"]
    for scheme in schemes:
        label = VERTICALS.get(scheme, SCHEME_LABELS[scheme])
        cells = []
        for name in datasets:
            values = groups[scheme, name]
            require(len(values) == plan["passes"], "incomplete scheme × dataset matrix")
            low, high = min(values), max(values)
            cells.append(f"{low:,.0f}" if len(values) == 1 else f"{low:,.0f}–{high:,.0f}")
        table.append("| " + label + " | " + " | ".join(cells) + " |")
    title = "Sustained mutations/s including the final flush and compaction drain."
    (folder / "throughput-matrix.md").write_text(
        "# Throughput by spending pattern\n\n" + title +
        f" One range per cell spans the {plan['passes']} run(s).\n\n" + "\n".join(table) +
        "\n\nThe CSV includes each pass, foreground throughput, headroom against the trace, "
        "head inspections, queue lengths, referenced rotations and bytes written.\n", encoding="utf-8")
    print(title + "\n" + "\n".join(table))
    if plot:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        fig, axes = plt.subplots(1, len(datasets), sharex=True, sharey=True,
                                 figsize=(3.0*len(datasets)+2.6, 4.8), layout="constrained")
        for ax, name in zip(axes, datasets):
            peak = next(r["busiest_second"] for r in rows if r["dataset"] == name)
            ax.axvline(peak/1e3, color="#a24a23", linestyle="--", lw=1)
            for y, scheme in enumerate(schemes):
                points = [v/1e3 for v in groups[scheme, name]]
                ax.plot([min(points), max(points)], [y,y], color="#326c89", lw=2)
                ax.scatter(points, [y]*len(points), color="#326c89", s=25)
            ax.set_title(name)
            ax.set_axisbelow(True)
            ax.grid(axis="x", alpha=.2)
        axes[0].set_yticks(range(len(schemes)), [VERTICALS.get(s, SCHEME_LABELS[s]) for s in schemes])
        axes[0].invert_yaxis()
        xmax = max(max(r["drained_per_s"], r["busiest_second"]) for r in rows)/1e3
        axes[0].set_xlim(0, xmax*1.06)
        fig.supxlabel("Thousands of UTXO mutations per second, including final drain\n"
                      "Dashed line marks the busiest second in the input trace", fontsize=10)
        fig.suptitle("Storage-backed throughput by spending pattern")
        fig.savefig(folder / "throughput-matrix.png", dpi=170)
        fig.savefig(folder / "throughput-matrix.pdf")
        plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--scratch", type=Path, default=REPO / "scratch")
    parser.add_argument("--trace", action="append", default=[], metavar="NAME=PATH")
    parser.add_argument("--initial", type=int, default=50_000_000)
    parser.add_argument("--warmup", type=int, help="common unmeasured prefix; default rounds one spend/initial UTXO up to a trace cycle")
    parser.add_argument("--allow-unswept-seed", action="store_true", help="smoke tests only: allow measurement before seed sweep")
    parser.add_argument("--transitions", type=int, default=1800)
    parser.add_argument("--passes", type=int, choices=(1, 2), default=2)
    parser.add_argument("--preset", choices=PRESETS, default="lowio")
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--measured-source", type=Path,
                        help="extracted Linux source snapshot used to build --binary")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--resume", action="store_true", help="continue the saved plan with its archived traces")
    mode.add_argument("--verify", action="store_true", help="verify and summarize a completed matrix offline")
    mode.add_argument("--plan-only", action="store_true", help="archive and check inputs and order without seeding a database")
    parser.add_argument("--plot", action="store_true", help="also write PNG/PDF from the completed matrix")
    args = parser.parse_args()
    folder = args.out.resolve()
    if args.verify or args.resume:
        require(not args.trace, "resume and verify use the already archived traces")
        plan = jsonfile(folder / "matrix-plan.json")
    else:
        traces = trace_inputs(args.trace)
        warmup = args.warmup if args.warmup is not None else mature_warmup(args.initial, next(iter(traces.values())))
        require(min(args.initial, warmup, args.transitions) > 0, "all benchmark sizes must be positive")
        plan = {"initial": args.initial, "warmup": warmup, "transitions": args.transitions,
                "preset": args.preset, "passes": args.passes, "require_seed_sweep": not args.allow_unswept_seed,
                "traces": {name: digest(path) for name, path in traces.items()},
                "schedule": schedule(list(traces), args.passes)}
        # Catch mismatched traffic before an expensive seed. Compare every group and elapsed interval.
        signature = None
        for path in traces.values():
            rows = jsonfile(path)["transitions"]
            require(signature is None or signature == rows, "all traces must preserve the same transition rows")
            signature = rows
        folder.mkdir(parents=True, exist_ok=False)
        (folder / "traces").mkdir()
        for name, path in traces.items():
            shutil.copyfile(path, folder / "traces" / f"{name}.json")
        save(folder / "matrix-plan.json", plan)
    for name, checksum in plan["traces"].items():
        require(digest(folder / "traces" / f"{name}.json") == checksum, f"archived {name} trace changed")
    if args.plan_only:
        print(f"Prepared {sum(len(block['schemes']) for block in plan['schedule'])} cases in {folder}. "
              f"Warm up {plan['warmup']:,} transitions and measure {plan['transitions']:,} in each.")
        return
    if not args.verify:
        for block in plan["schedule"]:
            child = folder / block["folder"]
            cmd = [sys.executable, str(REPO / "tools/run_storage_io.py"), "--out", str(child),
                   "--scratch", str(args.scratch.resolve()), "--trace", str(folder / "traces" / f"{block['dataset']}.json"),
                   "--presets", plan["preset"], "--schemes", *block["schemes"]]
            for key in ("initial", "warmup", "transitions"):
                cmd.extend(["--" + key, str(plan[key])])
            if args.binary:
                cmd.extend(["--binary", str(args.binary.resolve())])
            if args.measured_source:
                cmd.extend(["--measured-source", str(args.measured_source.resolve())])
            if plan["require_seed_sweep"]:
                cmd.append("--require-seed-sweep")
            if args.resume and (child / "manifest.json").exists():
                cmd.append("--resume")
            subprocess.run(cmd, cwd=REPO, check=True)
    report(folder, plan, collect(folder, plan), args.plot)


if __name__ == "__main__":
    main()
