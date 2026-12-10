"""Validate paired persistent Criterion and process CPU samples and print one CSV row per case."""

import argparse
import csv
from pathlib import Path
from statistics import mean
import sys

from criterion_report import audit_fixtures, direct_reads, read


def records(archive):
    audits = audit_fixtures(archive)
    cpu_dir = archive / "quhash-fixtures" / "cpu"
    sidecars = set(cpu_dir.glob("*.json"))
    cases = sorted(archive.glob("commitments_*/*/*/new/benchmark.json"))
    if not cases:
        raise ValueError(f"{archive}: no persistent Criterion cases found")
    for path in cases:
        bench = read(path)
        family, profile, scope, scheme = bench["full_id"].split("/")
        fixture = audits[profile, scheme]
        cfg = fixture["config"]
        criterion = fixture["criterion"]
        workers, db_threads = cfg["threads"], cfg["db_threads"]
        sidecar = cpu_dir / f"{profile}-{scope}-{scheme}-{workers}t.json"
        cpu = read(sidecar)
        sidecars.remove(sidecar)
        native = read(path.with_name("sample.json"))
        samples = cpu["samples"]
        changes = fixture["adds"] + fixture["removes"]
        if (family != "commitments" or path.parents[1] != archive / f"commitments_{profile}" / scope / scheme
                or (cpu["profile"], cpu["scope"], cpu["scheme"], cpu["workers"], cpu["db_threads"])
                != (profile, scope, scheme, workers, db_threads)
                or changes <= 0 or changes != criterion["changes_per_iteration"]
                or changes != bench["throughput"]["Elements"] or not cpu["clock"] or cpu["clock_units_ns"] <= 0):
            raise ValueError(f"{sidecar}: case metadata or mutation count mismatch")
        if (criterion["sampling_mode"] != "flat" or native["sampling_mode"] != "Flat"
                or len(samples) != criterion["samples"] or len(samples) < 10
                or len(samples) != len(native["times"]) or [s["iters"] for s in samples] != native["iters"]):
            raise ValueError(f"{sidecar}: samples do not pair with native flat Criterion iterations")
        for index, (s, outer) in enumerate(zip(samples, native["times"])):
            if s["iters"] <= 0 or not 0 < s["wall_ns"] <= outer or s["cpu_ns"] < 0:
                raise ValueError(f"{sidecar}: invalid paired timing in sample {index}")

        # Flat Criterion gives each sample mean equal weight. Both clocks cover the same replays.
        wall = mean(s["wall_ns"] / s["iters"] for s in samples)
        work = mean(s["cpu_ns"] / s["iters"] for s in samples)
        sim = fixture.get("simulated_ns", 0)
        yield dict(archive=str(archive), profile=profile, scope=scope, scheme=scheme, workers=workers,
                   db_threads=db_threads, direct_reads=direct_reads(fixture, scope), clock=cpu["clock"],
                   initial_utxos=cfg["initial"], transitions=cfg["transitions"], adds=fixture["adds"],
                   removes=fixture["removes"], mutations=changes, samples=len(samples),
                   iterations=sum(s["iters"] for s in samples), wall_ms=wall/1e6, cpu_ms=work/1e6,
                   cpu_us_per_mutation=work/(1e3*changes), busy_cores=work/wall, mutations_per_s=changes*1e9/wall,
                   simulated_s=sim/1e9 if sim else None, cpu_s_per_simulated_s=work/sim if sim else None,
                   workload_fingerprint=fixture["workload_fingerprint"], state_fingerprint=fixture["state_fingerprint"],
                   final_root=fixture["final_root"])
    if sidecars:
        raise ValueError(f"{archive}: CPU sidecars without native cases: {sorted(sidecars)}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archives", metavar="ARCHIVE", type=Path, nargs="+")
    args = parser.parse_args()
    try:
        rows = [row for archive in args.archives for row in records(archive)]
    except (KeyError, OSError, ValueError) as error:
        parser.exit(1, f"{parser.prog}: {error}\n")
    writer = csv.DictWriter(sys.stdout, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)


if __name__ == "__main__":
    main()
