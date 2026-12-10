"""Run, resume, or verify the sustained RocksDB I/O counter matrix."""

import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import time

from io_device import choose_device, delta, snapshot


REPO = Path(__file__).resolve().parents[1]
TRACE = REPO / "calibration/simpa-1s.json"
DEFAULT_SCHEMES = ["page-merge-disk", "muhash", "store"]
SCHEMES = [*DEFAULT_SCHEMES, "dense-32-leaf-cache", "page-merge", "page-merge-reuse75",
           "page-merge-adaptive", "page-merge-adaptive-reuse75"]
MEASURED_SOURCE_SHA256 = "0e86daef61875995ddb4e8360177670a4d0f1f43a2dc28187a9527493575374d"
MEASURED_REVISION = "ecc3a794b48d0e27ac720d11ac417b981a68983bae917c0b42e985ca46d1506c"
CURRENT_SUITE = "blake2b-384/blake2b-256-root"
LEGACY_SUITE = "blake3-256"
ROOT_FAMILY = {"page-merge-disk": "page-merge", "page-merge-reuse75": "page-merge",
               "page-merge-adaptive-reuse75": "page-merge-adaptive"}
PRESETS = ["default", "lowio"]
KASPA_REV = "68cf8a51ff7c39a82b85d85c85eb818a51c2b6d1"
PHASES = (("foreground", "before", "replay_end"),
          ("drain", "replay_end", "drain_end"), ("total", "before", "drain_end"))
SETTINGS = {"initial": 50_000_000, "transitions": 1800, "workers": 8,
            "db_threads": 8, "open_files": 512, "cache_entries": 65_536,
            "page_size": 64, "seed": 424242}


def utc():
    return datetime.now(timezone.utc).isoformat()


def jsonfile(path):
    return json.loads(path.read_text(encoding="utf-8"))


def save(path, obj):
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def source_digest(root=REPO):
    # An unpacked source bundle and a clean checkout on Linux must hash alike.
    files = [root / path for path in ("Cargo.toml", "Cargo.lock", "tools/io_device.py",
                                       "tools/run_storage_io.py")]
    files.extend((root / "src").rglob("*.rs"))
    h = hashlib.sha256()
    for path in sorted(files, key=lambda p: p.relative_to(root).as_posix()):
        h.update(path.relative_to(root).as_posix().encode() + b"\0")
        h.update(hashlib.sha256(path.read_bytes().replace(b"\r\n", b"\n")).digest())
    return h.hexdigest()


def output(command, cwd=REPO):
    return subprocess.check_output(command, cwd=cwd, text=True).strip()


def baseline_warmup(initial, trace=TRACE):
    rows = jsonfile(trace)["transitions"]
    pops = 6 * sum(g["removes"] for row in rows for g in row["groups"])
    if not pops:
        raise ValueError("a deletion-free trace needs an explicit warmup")
    return len(rows) * ((initial + pops - 1) // pops)


def schedule(schemes, presets, repeats):
    # Alternate the preset between adjacent cells and reverse the entire order on repeat two.
    pairs = [(presets[(i + j) % len(presets)], scheme)
             for j in range(len(presets)) for i, scheme in enumerate(schemes)]
    return [{"id": f"r{r+1:02}-{p}-{s}", "repeat": r + 1, "scheme": s, "preset": p}
            for r in range(repeats) for p, s in (pairs if r % 2 == 0 else reversed(pairs))]


def idle(path, device):
    start = snapshot(device)
    time.sleep(4)
    end = snapshot(device)
    save(path, {"before": start, "after": end, "elapsed_ns": end["unix_ns"] - start["unix_ns"],
                "delta": delta(start, end)})


def normalize_case(raw):
    if "component_cache_limit_bytes" in raw:
        block = raw["rocksdb_block_cache_capacity_bytes"]
        if raw["component_cache_limit_bytes"] != 100 * 2**20 or block != 32 * 2**20:
            raise ValueError("I/O case exceeds the component cache policy")
    mutations = raw["logical"]["adds"] + raw["logical"]["removes"]
    if mutations <= 0:
        raise ValueError("empty measured mutation trace")
    expected = list(range(450, raw["config"]["transitions"], 450))
    if [row["transitions"] for row in raw["checkpoints"]] != expected:
        raise ValueError("replay checkpoints do not match the measured range")
    chain = [raw["before"], *raw["checkpoints"], raw["replay_end"], raw["drain_end"]]
    if any(a["elapsed_ns"] >= b["elapsed_ns"] for a, b in zip(chain, chain[1:])):
        raise ValueError("replay phase timestamps are out of order")
    for a, b in zip(chain, chain[1:]):
        if any(b["engine"]["counters"][k] < v for k, v in a["engine"]["counters"].items()):
            raise ValueError("engine counter regressed between replay checkpoints")
    phases = {}
    for name, first, last in PHASES:
        a, b = raw[first], raw[last]
        dd = delta(a["device"], b["device"])
        counters = a["engine"]["counters"]
        after = b["engine"]["counters"]
        if set(counters) != set(after):
            raise ValueError("database ticker set changed")
        ed = {k: after[k] - v for k, v in counters.items()}
        if any(v < 0 for v in ed.values()):
            raise ValueError("database ticker regressed")
        elapsed = b["device"]["unix_ns"] - a["device"]["unix_ns"]
        if elapsed <= 0:
            raise ValueError("device snapshot timestamps are out of order")
        phases[name] = {
            "device": dd, "engine": ed, "device_interval_ns": elapsed,
            "device_per_1k_mutations": {k: v * 1000 / mutations for k, v in dd.items()},
        }
    return {"mutations": mutations, "phases": phases}


def check_current_case(path, require_seed_sweep=False):
    raw = jsonfile(path)
    if raw.get("queue_hash_suite") != CURRENT_SUITE or raw.get("queue_hash_bytes") != 48:
        raise ValueError(f"{path} needs a current io-replay binary with 48-byte inner digests")
    if require_seed_sweep and raw["config"]["scheme"].startswith("page-merge") and raw["warmup_swept_seed"] is not True:
        raise ValueError(f"{path}: pre-roll ended before the cleaner reached the last seed entry")
    normalize_case(raw)


def verify(folder, ref=None):
    host = jsonfile(folder / "manifest.json")
    suite = host.get("queue_hash_suite", LEGACY_SUITE)
    if suite not in (CURRENT_SUITE, LEGACY_SUITE):
        raise ValueError(f"unknown queue hash suite {suite}")
    truth, roots, families, cases = None, {}, {}, []
    for cell in host["cases"]:
        raw = jsonfile(folder / cell["id"] / "case.json")
        if (raw["schema_version"] != 1 or raw["rusty_kaspa_expected"] != KASPA_REV
                or raw["queue_hash_suite"] != suite
                or not raw["parallel_frames"] or not raw["parallel_parent_reads"]):
            raise ValueError(f"{cell['id']} used unexpected features or fixture revision")
        if suite == CURRENT_SUITE:
            if raw.get("queue_hash_bytes") != 48 or "component_cache_limit_bytes" not in raw:
                raise ValueError(f"{cell['id']} lacks 48-byte digests or a component cache budget")
            if cell["scheme"].startswith("page-merge"):
                swept = raw["warmup_pops"] >= host["settings"]["initial"]
                if raw["warmup_swept_seed"] != swept:
                    raise ValueError(f"{cell['id']} reports inconsistent seed sweep coverage")
            if cell["scheme"] == "dense-32-leaf-cache":
                cache = raw["dense_digest_cache"]
                used = sum(cache[k] for k in ("leaf_capacity_bytes", "internal_capacity_bytes", "index_capacity_bytes"))
                if (used > cache["app_budget_bytes"] or cache["app_budget_bytes"] +
                        raw["rocksdb_block_cache_capacity_bytes"] > raw["component_cache_limit_bytes"]):
                    raise ValueError(f"{cell['id']} exceeds the dense component cache budget")
            if cell["scheme"].endswith("reuse75") and raw["reuse_stats"] is None:
                raise ValueError(f"{cell['id']} lacks page reuse counters")
        for k in ("scheme", "preset"):
            if raw["config"][k] != cell[k]:
                raise ValueError(f"{cell['id']} has wrong {k}")
        for k, v in host["settings"].items():
            if raw["config"][k] != v:
                raise ValueError(f"{cell['id']} has wrong {k}, expected {v}")
        if raw["before"]["device"]["device"] != host["device"]:
            raise ValueError("fixture measured the wrong device")
        if raw["warmup_live"] + raw["logical"]["adds"] - raw["logical"]["removes"] != raw["final_live"]:
            raise ValueError("live size inconsistent with recorded mutations")
        identity = {k: raw[k] for k in ("warmup_live", "final_live", "state_fingerprint",
                                        "workload_fingerprint")}
        identity.update({k: raw["logical"][k] for k in ("adds", "removes")})
        if not identity["state_fingerprint"] or not identity["workload_fingerprint"]:
            raise ValueError("missing fixture identity")
        if truth is None:
            truth = identity
        if truth != identity:
            raise ValueError(f"{cell['id']} has a different workload or UTXO state")
        root = [raw["warmup_root"], raw["final_root"]]
        if roots.setdefault(cell["scheme"], root) != root:
            raise ValueError(f"different roots across presets/repeats for {cell['scheme']}")
        family = ROOT_FAMILY.get(cell["scheme"], cell["scheme"])
        if families.setdefault(family, root) != root:
            raise ValueError(f"different roots within the {family} logical policy")
        result = {**cell, **normalize_case(raw)}
        cases.append(result)
    if ref:
        peer = jsonfile(ref / "summary.json")
        if peer["workload"] != truth or any(peer["roots"].get(s) != root for s, root in roots.items()):
            raise ValueError("reference workload, state or same-scheme roots differ")
        other_manifest = jsonfile(ref / "manifest.json")
        if suite != other_manifest.get("queue_hash_suite", LEGACY_SUITE):
            raise ValueError("reference has a different queue hash suite")
        for key in ("kaspa_revision", "trace_sha256", "source_sha256", "settings"):
            if host[key] != other_manifest[key]:
                raise ValueError(f"reference has different {key}")
    summary = {"schema": 1, "workload": truth, "roots": roots, "cases": cases}
    save(folder / "summary.json", summary)
    with (folder / "counters.csv").open("w", newline="", encoding="utf-8") as out:
        writer = csv.writer(out)
        writer.writerow(["id", "scheme", "preset", "repeat", "phase", "layer", "counter",
                         "raw", "mutations", "per_1000_mutations"])
        for case in cases:
            for phase, data in case["phases"].items():
                for layer in ("engine", "device"):
                    for key, value in data[layer].items():
                        writer.writerow([case["id"], case["scheme"], case["preset"], case["repeat"],
                                         phase, layer, key, value, case["mutations"],
                                         value * 1000 / case["mutations"]])
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True, help="new artifact directory")
    parser.add_argument("--scratch", type=Path, default=REPO / "scratch")
    parser.add_argument("--binary", type=Path, default=REPO / "target/release" /
                        ("io-replay.exe" if os.name == "nt" else "io-replay"))
    parser.add_argument("--measured-source", type=Path,
                        help="extracted Linux source snapshot used to build --binary")
    parser.add_argument("--device", help="optional device; checked against the scratch filesystem")
    parser.add_argument("--trace", type=Path, default=TRACE, help="replay trace, including the spend selection policy")
    parser.add_argument("--require-seed-sweep", action="store_true", help="stop after the first queue case with an unswept seed")
    parser.add_argument("--resume", action="store_true", help="reuse a matching manifest and completed cases")
    parser.add_argument("--verify", action="store_true", help="verify a completed artifact without running")
    parser.add_argument("--reference", type=Path, help="compare identity and roots with a completed artifact")
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--schemes", nargs="+", choices=SCHEMES, default=DEFAULT_SCHEMES,
                        help="default: page-merge-disk, muhash and store")
    parser.add_argument("--presets", nargs="+", choices=PRESETS, default=PRESETS)
    parser.add_argument("--warmup", type=int, help="common pre-roll; default targets a seed sweep at six pops per spend")
    for key, v in SETTINGS.items():
        parser.add_argument("--" + key.replace("_", "-"), type=int, default=v)
    args = parser.parse_args()
    folder = args.out.resolve()
    if args.verify:
        verify(folder, args.reference)
        print(f"Verified {folder / 'summary.json'}")
        return
    if args.repeats < 1 or len(set(args.schemes)) != len(args.schemes) or len(set(args.presets)) != len(args.presets):
        parser.error("need a positive repeat count and unique schemes/presets")
    scratch = args.scratch.resolve()
    scratch.mkdir(parents=True, exist_ok=True)
    exe = args.binary.resolve(strict=True)
    trace = args.trace.resolve(strict=True)
    device = choose_device(scratch, args.device)
    probe = snapshot(device)
    settings = {k: getattr(args, k) for k in SETTINGS}
    settings["warmup"] = baseline_warmup(args.initial, trace) if args.warmup is None else args.warmup
    cases = schedule(args.schemes, args.presets, args.repeats)
    source = args.measured_source.resolve(strict=True) if args.measured_source else REPO
    checksum = source_digest(source)
    if args.measured_source and checksum != MEASURED_SOURCE_SHA256:
        parser.error("source snapshot differs from the published Linux measurement")
    kaspa = source / "../../rusty-kaspa"
    revision = output(["git", "rev-parse", "HEAD"], kaspa)
    if revision != KASPA_REV:
        parser.error(f"expected Rusty Kaspa {KASPA_REV}; found {revision}")
    runner_revision = output(["git", "rev-parse", "HEAD"])
    manifest = {
        "schema": 1, "queue_hash_suite": CURRENT_SUITE, "host": platform.node(), "platform": platform.platform(),
        "rustc": output(["rustc", "-Vv"]), "kaspa_revision": revision,
        "runner_revision": runner_revision,
        "bench_revision": MEASURED_REVISION if args.measured_source else runner_revision,
        "source_status": "" if args.measured_source else output(["git", "status", "--short", "--", "src", "tools", "Cargo.toml", "Cargo.lock"]),
        "executable_sha256": digest(exe), "trace_sha256": digest(trace),
        "source_sha256": checksum, "python": platform.python_version(),
        "settings": settings, "cases": cases, "device": device, "device_source": probe["source"],
        "device_scope": probe["scope"], "scratch": str(scratch), "created_utc": utc(),
        "scratch_free_bytes": shutil.disk_usage(scratch).free,
    }
    if sys.platform == "linux":
        layout_cmd = ["lsblk", "-J", "-o", "NAME,TYPE,MODEL,SIZE,ROTA,TRAN,PKNAME,MOUNTPOINT"]
        manifest["block_layout"] = json.loads(output(layout_cmd))
        manifest["filesystem"] = json.loads(output(["findmnt", "-J", "-T", str(scratch)]))
        manifest["host_mem_total"] = Path("/proc/meminfo").read_text().splitlines()[0]
        manifest["cpu_affinity"] = sorted(os.sched_getaffinity(0))
    if args.resume:
        prior = jsonfile(folder / "manifest.json")
        for key in ("host", "device", "scratch", "executable_sha256", "source_sha256", "trace_sha256", "settings", "cases", "queue_hash_suite"):
            if prior.get(key) != manifest[key]:
                parser.error(f"cannot resume with different {key}")
    else:
        folder.mkdir(parents=True, exist_ok=False)
        save(folder / "manifest.json", manifest)
    env = {k: v for k, v in os.environ.items() if not k.startswith("QUHASH_")}
    env.update({"QUHASH_IO_PYTHON": sys.executable, "QUHASH_IO_DEVICE": device,
                "PYTHONDONTWRITEBYTECODE": "1"})
    for i, cell in enumerate(cases, 1):
        case_dir = folder / cell["id"]
        path = case_dir / "case.json"
        pending = case_dir / "case.pending.json"
        if args.resume and pending.exists() and not path.exists():
            check_current_case(pending, args.require_seed_sweep)
            pending.replace(path)
        if args.resume and path.exists():
            check_current_case(path, args.require_seed_sweep)
            continue
        case_dir.mkdir(exist_ok=args.resume)
        command = [str(exe), "--scheme", cell["scheme"], "--preset", cell["preset"],
                   "--output", str(case_dir / "case.pending.json"), "--scratch", str(scratch),
                   "--trace", str(trace)]
        for k, v in settings.items():
            command += ["--" + k.replace("_", "-"), str(v)]
        print(f"{utc()} [{i}/{len(cases)}] {cell['id']} ({probe['scope']} {device})", flush=True)
        idle(case_dir / "idle.json", device)
        with (case_dir / "driver.log").open("wb") as log:
            subprocess.run(command, env=env, cwd=source, stdout=log, stderr=subprocess.STDOUT, check=True)
        check_current_case(pending, args.require_seed_sweep)
        pending.replace(path)
    summary = verify(folder, args.reference)
    print(f"Verified {len(summary['cases'])} cases in {folder}")


if __name__ == "__main__":
    main()
