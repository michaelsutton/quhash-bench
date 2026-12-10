"""Run two reversed Criterion passes over the same prepared Windows/Linux fixture."""

import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import platform
from statistics import mean
import subprocess

from bench_support import REPO, TRACE, bench_executable, host_cpu
from persistent_cpu_report import records


BASE = "page-reuse"
SUITES = {
    "b2-384": ("", "blake2b-384/blake2b-256-root", 48),
    "b2-256": (",queue-blake2b-256", "blake2b-256/blake2b-256-root", 32),
    "b3-256": (",queue-blake3", "blake3-256", 32),
}
WORKERS = (1, 8, 2, 4)


def schedule():
    runs = []
    for i, workers in enumerate(WORKERS):
        suites = ["native", "b2-384", "b2-256"]
        suites = suites[i % 3:] + suites[:i % 3]
        if workers == 8:
            suites.append("b3-256")
        runs.extend((suite, workers) for suite in suites)
    return runs


def run_case(folder, suite, workers, exe, prepare=False, reverse=False):
    scope = ("full,commitment" if reverse else "commitment,full") if workers == 8 else "commitment"
    if prepare:
        scope = "commitment"
    scheme = "muhash" if suite == "native" else "page-merge"
    actual_suite = "b2-384" if suite == "native" else suite
    cfg = {k: v for k, v in os.environ.items() if not k.startswith("QUHASH_")}
    folder.mkdir(parents=True, exist_ok=False)
    cfg.update(CRITERION_HOME=str(folder), QUHASH_SCRATCH=str(REPO / "scratch"),
               QUHASH_PREPARED_DIR=str(REPO / "scratch/prepared"), QUHASH_TRACE_FILE=str(TRACE),
               QUHASH_PROFILES="simpa-1s", QUHASH_SCHEMES=scheme, QUHASH_INITIAL="2000000",
               QUHASH_PREROLL="270", QUHASH_TRANSITIONS="16", QUHASH_THREADS=str(workers),
               QUHASH_DB_THREADS="8", QUHASH_PAGE_SIZE="64", QUHASH_BLOCK_CACHE_MIB="32",
               QUHASH_PARALLEL_READS="true", QUHASH_SCOPES=scope, QUHASH_CPU="true",
               QUHASH_WARMUP_MS="100", QUHASH_MEASUREMENT_MS="200", QUHASH_SAMPLES="10")
    print(folder.name, scope, flush=True)
    with (folder / "criterion.log").open("w") as output:
        subprocess.run([str(exe), *(["--test"] if prepare else ["--bench", "--noplot"])],
                       cwd=REPO, env=cfg, stdout=output, stderr=subprocess.STDOUT, check=True)
    audit = json.loads((folder / "quhash-fixtures" / f"simpa-1s-{scheme}.json").read_text())
    if (audit["queue_hash_suite"], audit["queue_hash_bytes"]) != SUITES[actual_suite][1:]:
        raise ValueError(f"unexpected suite in {folder}")
    return audit


def write_csv(path, rows):
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def summarize(out):
    rows, workload, roots, queue = [], set(), {}, set()
    for p in (1, 2):
        for suite, workers in schedule():
            folder = out / f"r{p}-{suite}-{workers}t"
            for row in records(folder):
                f = json.loads((folder / "quhash-fixtures" /
                                f"simpa-1s-{row['scheme']}.json").read_text())["fixture"]
                cfg = f["config"]
                if (row["workers"] != workers or row["db_threads"] != 8 or not f["prepared_fixture"]["hit"]
                        or f["component_cache_limit_bytes"] != 100 * 2**20 or cfg["block_cache_mib"] != 32):
                    raise ValueError(f"expected verified prepared fixture and bounded caches in {folder}")
                workload.add((row["workload_fingerprint"], f["warmup_state_fingerprint"], row["state_fingerprint"],
                              row["mutations"], cfg["warmup"], cfg["transitions"], cfg["initial"]))
                expected = f["warmup_root"], f["final_root"]
                if roots.setdefault(suite, expected) != expected:
                    raise ValueError(f"inconsistent {suite} root")
                if suite != "native":
                    queue.add((f["pops"], f["rotated"], f["pages"], f["queue_len"]))
                rows.append(dict(suite=suite, scope=row["scope"], workers=workers, run=p,
                                 wall_ms=row["wall_ms"], cpu_ms=row["cpu_ms"],
                                 batch_bytes=f[row["scope"] + "_write_batch"]["bytes"],
                                 mutations=row["mutations"], samples=row["samples"]))
    if len(workload) != 1 or len(queue) != 1:
        raise ValueError("workload, UTXO state, or cross-width queue trajectory differs")
    summary = []
    for suite, workers in schedule():
        for scope in (("commitment", "full") if workers == 8 else ("commitment",)):
            pair = [r for r in rows if (r["suite"], r["workers"], r["scope"]) == (suite, workers, scope)]
            if len(pair) != 2 or pair[0]["batch_bytes"] != pair[1]["batch_bytes"]:
                raise ValueError("expected two matched passes")
            result = dict(suite=suite, scope=scope, workers=workers,
                          mutations=pair[0]["mutations"], batch_bytes=pair[0]["batch_bytes"])
            for key in ("wall_ms", "cpu_ms"):
                values = [r[key] for r in pair]
                result.update({key: mean(values), key+"_min": min(values), key+"_max": max(values)})
            summary.append(result)
    write_csv(out / "runs.csv", rows)
    write_csv(out / "summary.csv", summary)
    print(out / "summary.csv", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path, help="fresh artifact directory")
    parser.add_argument("--summarize", action="store_true", help="validate and summarize existing runs")
    args = parser.parse_args()
    out = args.out.resolve()
    if args.summarize:
        summarize(out)
        return
    out.mkdir(parents=True, exist_ok=False)
    bins = {key: bench_executable("commitments", BASE + spec[0]) for key, spec in SUITES.items()}
    bins["native"] = bins["b2-384"]
    cells = schedule()
    cpu, affinity = host_cpu()
    manifest = dict(host=platform.platform(), cpu=cpu, logical_cpu_affinity=affinity,
                    trace_sha256=hashlib.sha256(TRACE.read_bytes()).hexdigest(),
                    git_head=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
                    implementation_dirty=bool(subprocess.check_output(
                        ["git", "status", "--porcelain", "--", "Cargo.toml", "src", "benches"], cwd=REPO).strip()),
                    executables={k: hashlib.sha256(v.read_bytes()).hexdigest() for k, v in bins.items()},
                    schedule=[cells, list(reversed(cells))])
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2)+"\n", encoding="utf-8")
    for suite in bins:
        run_case(out / ("prepare-"+suite), suite, 8, bins[suite], prepare=True)
    for p, order in enumerate((cells, list(reversed(cells))), 1):
        for suite, workers in order:
            run_case(out / f"r{p}-{suite}-{workers}t", suite, workers, bins[suite], reverse=p == 2)
    summarize(out)


if __name__ == "__main__":
    main()
