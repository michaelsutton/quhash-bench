"""Run a matched 16-transition Criterion panel against reusable 2M-UTXO databases."""
import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import time

from persistent_cpu_report import records
from io_throughput import trace_rates


REPO = Path(__file__).resolve().parents[1]
SUITE = "blake2b-384/blake2b-256-root"
DEFAULT_SCHEMES = {
    "muhash": "MuHash",
    "dense-32-leaf-cache": "Dense Merkle (bounded)",
    "page-merge": "QuHash",
    "page-merge-reuse75": "QuHash + page reuse",
}
SCHEMES = {**DEFAULT_SCHEMES, "page-merge-frame": "QuHash + packed frames"}
TRACE = REPO / "calibration/simpa-1s.json"


def executable(features="page-reuse"):
    command = ["cargo", "bench", "--locked", "--features", features,
               "--bench", "commitments", "--no-run", "--message-format=json-render-diagnostics"]
    output = subprocess.check_output(command, text=True, cwd=REPO)
    for line in output.splitlines():
        record = json.loads(line)
        if record.get("executable") and record["target"]["name"] == "commitments":
            return Path(record["executable"])
    raise RuntimeError("Cargo did not return the commitments executable")


def summary(folder, schemes):
    rows = list(records(folder))
    if {row["scheme"] for row in rows} != set(schemes) or len(rows) != len(schemes):
        raise ValueError("incomplete comparison panel")
    signatures, queue_states = set(), set()
    for row in rows:
        scheme = row["scheme"]
        profile = row["profile"]
        audit = json.loads((folder / "quhash-fixtures" / f"{profile}-{scheme}.json").read_text())
        f = audit["fixture"]
        if (audit["queue_hash_suite"] != SUITE or audit["queue_hash_bytes"] != 48
                or row["scope"] != "full" or f["component_cache_limit_bytes"] != 100 * 2**20):
            raise ValueError(f"unexpected hash, cache or scope for {scheme}")
        cfg = f["config"]
        signatures.add((row["workload_fingerprint"], row["state_fingerprint"], f["warmup_state_fingerprint"],
                        row["mutations"], cfg["initial"], cfg["warmup"], cfg["transitions"],
                        row["workers"], row["db_threads"], cfg["block_cache_mib"], cfg["page_size"]))
        if scheme.startswith("page-merge"):
            queue_states.add((f["warmup_root"], f["final_root"], f["pops"], f["rotated"]))
        path = folder / f"commitments_{profile}" / "full" / scheme / "new/estimates.json"
        estimate = json.loads(path.read_text())["mean"]
        ci = estimate["confidence_interval"]
        if ci["confidence_level"] != 0.95:
            raise ValueError("expected 95% Criterion interval")
        row.update(label=SCHEMES[scheme], elapsed_ms=estimate["point_estimate"]/1e6,
                   low_ms=ci["lower_bound"]/1e6, high_ms=ci["upper_bound"]/1e6,
                   throughput=row["mutations"]*1e9/estimate["point_estimate"],
                   warmup_inspected=f["warmup_pops"], inspected=f["pops"], rotated=f["rotated"],
                   referenced_events=(f.get("reuse_stats") or {}).get("referenced_events", 0),
                   batch_bytes=f["full_write_batch"]["bytes"],
                   prepared_hit=f["prepared_fixture"]["hit"],
                   fixture_setup_s=f["prepared_fixture"]["setup_ms"]/1000)
        row.pop("archive")
    if len(signatures) != 1:
        raise ValueError("schemes did not exercise the same UTXO workload and cache settings")
    if len(queue_states) > 1:
        raise ValueError("page storage changed the logical queue")
    rows.sort(key=lambda row: list(SCHEMES).index(row["scheme"]))
    with (folder / "comparison.csv").open("w", newline="", encoding="utf-8") as out:
        writer = csv.DictWriter(out, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    for r in rows:
        print(f"{r['label']:24} {r['elapsed_ms']:7.1f} ms   {r['throughput']:10,.0f} mutations/s")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, help="new result directory (default: target/fast-runs/TIMESTAMP)")
    parser.add_argument("--prepared", type=Path, default=REPO / "scratch/prepared")
    parser.add_argument("--only", nargs="+", choices=SCHEMES, default=list(DEFAULT_SCHEMES))
    parser.add_argument("--prepare-only", action="store_true", help="prepare and exercise once without timing")
    parser.add_argument("--verify-prepared", action="store_true", help="checksum every file in a reused template")
    parser.add_argument("--initial", type=int, default=2_000_000)
    parser.add_argument("--page-size", type=int, default=64, help="maximum signed events per queue page")
    parser.add_argument("--trace", type=Path, default=TRACE, help="replay trace; filename stem labels the dataset")
    parser.add_argument("--preroll", type=int, default=270, help="untimed transitions (270 = six Simpa cycles)")
    args = parser.parse_args()
    trace = args.trace.resolve(strict=True)
    if not re.fullmatch(r"[A-Za-z0-9_-]+", trace.stem):
        parser.error("trace filename stem must use letters, digits, hyphens or underscores")
    if min(args.initial, args.page_size) <= 0 or args.preroll < 0 or len(set(args.only)) != len(args.only):
        parser.error("need positive initial and page sizes, nonnegative pre-roll and unique schemes")
    if args.page_size > 64 and "page-merge-reuse75" in args.only:
        parser.error("page reuse supports at most 64 events per page; use --only page-merge for larger pages")
    started = datetime.now(timezone.utc)
    folder = (args.out or REPO / "target/fast-runs" / started.strftime("%Y%m%d-%H%M%S-%f")).resolve()
    exe = executable()
    folder.mkdir(parents=True, exist_ok=False)
    env = {k: v for k, v in os.environ.items() if not k.startswith("QUHASH_")}
    env.update(QUHASH_PREPARED_DIR=str(args.prepared.resolve()),
               QUHASH_SCRATCH=str(Path(os.environ.get("QUHASH_SCRATCH", REPO / "scratch")).resolve()),
               CRITERION_HOME=str(folder), QUHASH_TRACE_FILE=str(trace), QUHASH_PROFILES=trace.stem,
               QUHASH_SCHEMES=",".join(args.only), QUHASH_SCOPES="full", QUHASH_CPU="true",
               QUHASH_INITIAL=str(args.initial), QUHASH_PREROLL=str(args.preroll), QUHASH_TRANSITIONS="16",
               QUHASH_THREADS="8", QUHASH_DB_THREADS="8", QUHASH_PARALLEL_READS="true",
               QUHASH_PAGE_SIZE=str(args.page_size), QUHASH_BLOCK_CACHE_MIB="32", QUHASH_SAMPLES="10",
               QUHASH_WARMUP_MS="100", QUHASH_MEASUREMENT_MS="200")
    if args.verify_prepared:
        env["QUHASH_VERIFY_PREPARED"] = "true"
    manifest = dict(platform=platform.system(), cpu=platform.processor() or platform.machine(),
                    started_utc=started.isoformat(), schemes=args.only, initial=args.initial,
                    preroll=args.preroll, transitions=16, page_size=args.page_size, hash_suite=SUITE,
                    trace_sha256=hashlib.sha256(trace.read_bytes()).hexdigest(), trace_profile=trace.stem,
                    executable_sha256=hashlib.sha256(exe.read_bytes()).hexdigest(),
                    commit=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
                    implementation_dirty=bool(subprocess.check_output(
                        ["git", "status", "--porcelain", "--", "src", "benches", "Cargo.toml", "Cargo.lock"],
                        cwd=REPO, text=True).strip()),
                    prepare_only=args.prepare_only, verify_prepared=args.verify_prepared)
    rates, _ = trace_rates(trace, {**manifest, "settings": {"warmup": args.preroll, "transitions": 16}})
    manifest["trace_peak_1s"] = rates["trace_peak_1s_per_s"]
    start = time.monotonic()
    command = [str(exe), "--test"] if args.prepare_only else [str(exe), "--bench", "--noplot"]
    subprocess.run(command, cwd=REPO, env=env, check=True)
    manifest["bench_process_seconds"] = time.monotonic() - start
    if not args.prepare_only:
        summary(folder, args.only)
    (folder / "fast-run.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(folder, flush=True)


if __name__ == "__main__":
    main()
