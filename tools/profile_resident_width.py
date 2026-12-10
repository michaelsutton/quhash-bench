"""Attribute the BLAKE2b width difference in Figure 1 using separately timed phases."""

import argparse
import csv
import gzip
import json
import os
from pathlib import Path
import subprocess

from run_resident_ladder import DEFAULT_OUT, REPO, SETTINGS, TRACE, build, read, sha


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help="completed resident ladder run directory")
    out = parser.parse_args().out.resolve()
    scratch = out / "checkpoints"
    if not scratch.is_dir() or not (out / "audits.json.gz").is_file():
        parser.error("complete run_resident_ladder.py in the same --out directory first")
    host = read(out / "manifest.json")
    with gzip.open(out / "audits.json.gz", "rt", encoding="utf8") as f:
        audits = json.load(f)
    schemes = ["blake2b-256", "blake2b-384"]
    exe = {scheme: build(scheme) for scheme in schemes}
    for scheme in schemes:
        assert sha(exe[scheme]) == host["binaries"][scheme]
    rows = []
    for run in range(1, 5):
        for scheme in (schemes if run % 2 else schemes[::-1]):
            case = scratch / f"width-phases-{run}-{scheme}"
            case.mkdir(exist_ok=True)
            env = {k:v for k,v in os.environ.items() if not k.startswith("QUHASH_")}
            env.update(SETTINGS, QUHASH_CPU="false", QUHASH_PHASES="true",
                       QUHASH_THREADS="8", QUHASH_SCHEMES="page-merge", QUHASH_TRACE_FILE=str(TRACE),
                       QUHASH_WARMUP_MS="400", QUHASH_MEASUREMENT_MS="1500", CRITERION_HOME=str(case))
            with (case/"criterion.log").open("wb") as log:
                subprocess.run([str(exe[scheme]), "--bench", "--noplot", "/profiled"], cwd=REPO,
                               env=env, stdout=log, stderr=subprocess.STDOUT, check=True)
            stem = "simpa-1s-page-merge-8t"
            audit = read(case/"ram-fixtures"/(stem+".json"))
            reference = next(c["fixture"] for c in audits if c["scheme"]==scheme and c["workers"]==8)
            assert audit["fixture"] == reference["fixture"] and audit["commitment"] == reference["commitment"]
            data = read(case/"ram-fixtures"/(stem+"-phases.json"))
            iters = read(case/"ram_simpa-1s_8t/page-merge/profiled/new/sample.json")["iters"]
            assert len(iters) == len(data["samples"]) == int(SETTINGS["QUHASH_SAMPLES"])
            m = audit["fixture"]["adds"] + audit["fixture"]["removes"]
            for i, (sample, n) in enumerate(zip(data["samples"], iters, strict=True), 1):
                assert sample["iters"] == n
                for phase, ns in zip(data["phases"], sample["phase_ns"], strict=True):
                    rows.append(dict(run=run, scheme=scheme, workers=8, sample=i, iterations=int(n),
                                     mutations=m, phase=phase, wall_ns=ns))
            print(f"Phase check {run}/4, {scheme}", flush=True)
    with (out/"width-phases.csv").open("w",newline="",encoding="utf8") as f:
        writer=csv.DictWriter(f,rows[0].keys(),lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()
