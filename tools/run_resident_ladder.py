"""Run and audit the Windows, resident-only Criterion experiment for report Figure 1."""

import argparse
import csv
import gzip
import hashlib
import json
import os
from pathlib import Path
import subprocess
from datetime import datetime, timezone

from bench_support import REPO, TRACE, bench_executable, host_cpu


DEFAULT_OUT = REPO / "target/reproduction/windows-resident-ladder"
SCHEMES = ["muhash", "blake3-256", "blake2b-256", "blake2b-384"]
FEATURES = {"blake3-256": "queue-blake3", "blake2b-256": "queue-blake2b-256", "blake2b-384": ""}
SUITES = {"blake3-256": "blake3-256", "blake2b-256": "blake2b-256/blake2b-256-root",
          "blake2b-384": "blake2b-384/blake2b-256-root"}
WORKERS = [1, 2, 4, 8]
# Four treatments, each occurring in each position and after each other treatment.
ORDERS = [(0, 1, 3, 2), (1, 2, 0, 3), (2, 3, 1, 0), (3, 0, 2, 1)]
SETTINGS = dict(QUHASH_PROFILES="simpa-1s", QUHASH_INITIAL="250000", QUHASH_PREROLL="45",
                QUHASH_TRANSITIONS="45", QUHASH_PAGE_SIZE="64", QUHASH_SEED="424242",
                QUHASH_CPU="true", QUHASH_PHASES="false", QUHASH_SAMPLES="10",
                QUHASH_WARMUP_MS="600", QUHASH_MEASUREMENT_MS="3000")


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read(path):
    return json.loads(path.read_text(encoding="utf8"))


def write(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf8")


def output(args):
    return subprocess.check_output(args, cwd=REPO, text=True).strip()


def build(suite):
    features = ",".join(filter(None, ["resident-kernel", FEATURES[suite]]))
    return bench_executable("ram", features)


def run_case(run, scheme, workers, exe, scratch):
    case = scratch / f"r{run}-{workers}t-{scheme}"
    case.mkdir(parents=True, exist_ok=True)
    logical_scheme = "muhash" if scheme == "muhash" else "page-merge"
    env = {k: v for k, v in os.environ.items() if not k.startswith("QUHASH_")}
    env.update(SETTINGS, QUHASH_SCHEMES=logical_scheme, QUHASH_THREADS=str(workers),
               QUHASH_TRACE_FILE=str(TRACE), CRITERION_HOME=str(case))
    with (case / "criterion.log").open("wb") as log:
        subprocess.run([str(exe), "--bench", "--noplot"], cwd=REPO, env=env, stdout=log,
                       stderr=subprocess.STDOUT, check=True)
    stem = f"simpa-1s-{logical_scheme}-{workers}t"
    audit = read(case / "ram-fixtures" / (stem + ".json"))
    measured = read(case / "ram-fixtures" / (stem + "-cpu.json"))
    native = case / f"ram_simpa-1s_{workers}t" / logical_scheme / "total/new"
    return dict(run=run, scheme=scheme, workers=workers, fixture=audit, clock=measured,
                criterion=read(native / "sample.json"), benchmark=read(native / "benchmark.json"))


def verify(cases, complete):
    seen, roots, bench_samples = set(), {}, []
    ref_fixture, work = None, None
    for case in cases:
        run, scheme, workers = (case[k] for k in ("run", "scheme", "workers"))
        assert (run, scheme, workers) not in seen
        seen.add((run, scheme, workers))
        a, cpu, native = case["fixture"], case["clock"], case["criterion"]
        fixture, c = a["fixture"], a["commitment"]
        logical = "muhash" if scheme == "muhash" else "page-merge"
        assert (a["scheme"], a["workers"], a["profile"]) == (logical, workers, SETTINGS["QUHASH_PROFILES"])
        assert (cpu["scheme"], cpu["workers"], cpu["profile"]) == (logical, workers, a["profile"])
        assert (a["initial"], a["preroll"], a["transitions"], a["page_size"], a["seed"]) == (250000,45,45,64,424242)
        suite = "blake2b-384" if scheme == "muhash" else scheme
        assert a["queue_hash_suite"] == SUITES[suite] and a["digest_bytes"] == (48 if suite == "blake2b-384" else 32)
        assert cpu["final_root"] == c["final_root"]
        assert roots.setdefault(scheme, (c["warm_root"],c["final_root"])) == (c["warm_root"],c["final_root"])
        ref_fixture = ref_fixture or fixture
        assert ref_fixture == fixture
        if logical == "page-merge":
            assert 0 < c["peak_queue_budget_charge_bytes"] <= 100 * 2**20
            queue_counts = c["work_per_trace"]
            work = queue_counts if work is None else work
            assert work == queue_counts
        m = fixture["adds"] + fixture["removes"]
        assert m == 198596 and case["benchmark"]["throughput"]["Elements"] == m
        assert cpu["clock"] == "GetProcessTimes (user + kernel)" and native["sampling_mode"] == "Flat"
        assert len(cpu["samples"]) == len(native["iters"]) == len(native["times"]) == int(SETTINGS["QUHASH_SAMPLES"])
        for sample, (row, n) in enumerate(zip(cpu["samples"], native["iters"], strict=True), 1):
            assert row["iters"] == n and row["wall_ns"] > 0 and row["cpu_ns"] > 0
            bench_samples.append(dict(run=run, scheme=scheme, workers=workers, sample=sample,
                                      iterations=row["iters"], mutations=m, wall_ns=row["wall_ns"], cpu_ns=row["cpu_ns"]))
    if complete:
        assert seen == {(i, s, w) for i in range(1, 5) for s in SCHEMES for w in WORKERS}
    return bench_samples


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help="new or matching resumable run directory")
    out = parser.parse_args().out.resolve()
    if os.name != "nt":
        raise SystemExit("This is the Windows experiment; the process-clock audit checks GetProcessTimes.")
    scratch = out / "checkpoints"
    if out.exists() and any(out.iterdir()) and not (out / "manifest.json").exists():
        parser.error("choose an empty directory or resume a run with an existing manifest")
    if (out / "manifest.json").exists() and not scratch.is_dir():
        parser.error("this directory contains archived results without run checkpoints; select a fresh --out")
    bins = {suite: build(suite) for suite in FEATURES}
    bins["muhash"] = bins["blake2b-384"]
    cpu, affinity = host_cpu()
    order = [(i+1, SCHEMES[s], WORKERS[w]) for i, worker_order in enumerate(ORDERS)
             for w in worker_order for s in ORDERS[(i+w) % 4]]
    sources = [REPO / "Cargo.toml", REPO / "Cargo.lock", *sorted((REPO / "src").rglob("*.rs")),
               REPO / "benches/ram.rs", *sorted((REPO / "benches/support").glob("*.rs")),
               REPO / "tools/bench_support.py", Path(__file__).resolve()]
    manifest = dict(settings=SETTINGS, cpu=cpu, affinity=affinity, order=order,
                    rust=output(["rustc","--version"]), bench_revision=output(["git","rev-parse","HEAD"]),
                    kaspa_revision=output(["git","-C","../../rusty-kaspa","rev-parse","HEAD"]),
                    trace_sha256=sha(TRACE), binaries={s: sha(x) for s,x in bins.items()},
                    source_sha256={p.relative_to(REPO).as_posix():sha(p) for p in sources})
    # Permit an interrupted run to resume only with identical inputs, code and binary digests.
    manifest_path = out / "manifest.json"
    if manifest_path.exists():
        saved = read(manifest_path)
        saved.pop("started_utc")
        assert saved == json.loads(json.dumps(manifest)), "move the previous result aside before changing the experiment"
    else:
        scratch.mkdir(parents=True, exist_ok=True)
        write(manifest_path, dict(manifest, started_utc=datetime.now(timezone.utc).isoformat()))
    cases = []
    for run, scheme, workers in order:
        saved = scratch / f"verified-{run}-{scheme}-{workers}.json"
        case = read(saved) if saved.exists() else run_case(run, scheme, workers, bins[scheme], scratch)
        cases.append(case)
        rows = verify(cases, complete=False)
        write(saved, case)
        elapsed = sum(x["wall_ns"] for x in rows[-10:])
        muts = sum(x["iterations"] * x["mutations"] for x in rows[-10:])
        print(f"{len(cases):2}/64  run {run}  {workers}w  {scheme}  {muts * 1e3 / elapsed:.2f} M changes/s", flush=True)
    rows = verify(cases, complete=True)
    with (out / "samples.csv").open("w", newline="", encoding="utf8") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    with gzip.open(out / "audits.json.gz", "wt", encoding="utf8") as f:
        json.dump(cases, f, separators=(",",":"))


if __name__ == "__main__":
    main()
