"""Materialize the two spend-order sensitivity traces from the pinned Simpa archive."""

import argparse
import hashlib
import json
from pathlib import Path


REPO = Path(__file__).resolve().parents[1]
SOURCE = REPO / "calibration/simpa-1s.json"
SOURCE_SHA256 = "1785d3cc0a418c56c00ab6b22f6772a67a06aa5bac004bf7990c6aa0282c1fb1"
PATTERNS = {"young-churn": "youngest-first", "spend-wave": "oldest-first"}


def prepare(out):
    original = SOURCE.read_bytes()
    if hashlib.sha256(original).hexdigest() != SOURCE_SHA256:
        raise ValueError("Simpa calibration differs from the pinned workload matrix input")
    archive = json.loads(original)
    out.mkdir(parents=True, exist_ok=True)
    print(f"uniform\t{SOURCE_SHA256}\t{SOURCE}")
    for name, policy in PATTERNS.items():
        payload = {**archive, "spend_pattern": policy}
        data = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
        path = out / f"{name}.json"
        if path.exists():
            if path.read_bytes() != data:
                raise ValueError(f"{path} already contains a different trace; use a fresh directory")
        else:
            path.write_bytes(data)
        print(f"{name}\t{hashlib.sha256(data).hexdigest()}\t{path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", default=REPO / "target/pattern-traces", type=Path)
    prepare(parser.parse_args().out)
