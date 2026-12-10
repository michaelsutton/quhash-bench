"""Print and check native estimates for a commitment or page-root Criterion archive."""

import argparse
import json
from pathlib import Path


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def audit_fixtures(archive):
    """Check paired inputs and final states before comparing time estimates."""
    audits = {}
    matched = {}
    for path in sorted((archive / "quhash-fixtures").glob("*.json")):
        archive_entry = read(path)
        data = archive_entry["fixture"]
        data["criterion"] = archive_entry["criterion"]
        profile, scheme = (data["config"][k] for k in ("profile", "scheme"))
        expected = tuple(data[k] for k in ("workload_fingerprint", "warmup_state_fingerprint",
                                         "state_fingerprint", "final_live", "adds", "removes"))
        if matched.setdefault(profile, expected) != expected:
            raise ValueError(f"unpaired workload or UTXO state for {profile}/{scheme}")
        audits[profile, scheme] = data
    return audits


def direct_reads(fixture, scope):
    """Check the policy for a native Criterion ID against its exercised scope."""
    if scope not in ("full", "commitment", "full-direct", "commitment-direct"):
        raise ValueError(f"unknown benchmark scope {scope}")
    expected = fixture["config"].get("direct_reads", False) or scope.endswith("-direct")
    criterion = fixture["criterion"]
    policies = criterion.get("exercised_scopes")
    if policies is None:
        if scope.endswith("-direct"):
            raise ValueError(f"missing direct-read audit for {scope}")
    elif (policies.get(scope, {}).get("direct_reads") is not expected or
          criterion.get("checks_each_sample_final_root") is not True):
        raise ValueError(f"missing scope or inconsistent audit for {scope}")
    if "block_cache_mib" in fixture["config"]:
        if fixture["config"]["block_cache_mib"] * 2**20 != fixture["rocksdb_block_cache_capacity_bytes"]:
            raise ValueError("RocksDB block cache differed from requested capacity")
    if "component_cache_limit_bytes" in fixture:
        ceiling = fixture["component_cache_limit_bytes"]
        block = fixture["rocksdb_block_cache_capacity_bytes"]
        dense = fixture.get("dense_digest_cache", {})
        if (ceiling != 100 * 2**20 or block > 32 * 2**20
                or block + dense.get("app_budget_bytes", 0) > ceiling):
            raise ValueError("commitment cache exceeded the benchmark budget")
        if fixture.get("final_queue_spend_index", {}).get("map_capacity_entries", 0):
            raise ValueError("QuHash retained an application-level spend map")
    return expected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    args = parser.parse_args()
    estimates = sorted(args.archive.rglob("new/estimates.json"))
    if not estimates:
        parser.error("no Criterion new/estimates.json files under the given archive")
    audits = audit_fixtures(args.archive)
    kernel_archive = not audits
    unit = "frame" if kernel_archive else "trace"
    rate_unit = "signed events/s" if kernel_archive else "UTXO changes/s"
    print(f"| Criterion case | SST reads | Samples | Mean ms/{unit} | 95% CI ms/{unit} | {rate_unit} |")
    print("|---|---|---:|---:|---:|---:|")
    for path in estimates:
        bench = read(path.with_name("benchmark.json"))
        samples = read(path.with_name("sample.json"))
        mean = read(path)["mean"]
        ci = mean["confidence_interval"]
        if ci["confidence_level"] != 0.95:
            parser.error(f"unexpected confidence level in {path}")
        time_ns = mean["point_estimate"]
        throughput = bench["throughput"]["Elements"]
        reads = "–"
        if bench["full_id"].startswith("commitments/"):
            _, profile, scope, scheme = bench["full_id"].split("/")
            fixture = audits.get((profile, scheme))
            if not fixture or throughput != fixture["adds"] + fixture["removes"]:
                parser.error(f"missing or mismatching audited mutations for {path}")
            reads = "direct" if direct_reads(fixture, scope) else "buffered"
        elif not bench["full_id"].startswith("page-roots/") or not kernel_archive:
            parser.error(f"unrecognized Criterion case in {path}")
        rate = f"{throughput * 1e9 / time_ns:,.0f}"
        print(f"| {bench['full_id']} | {reads} | {len(samples['iters'])} | {time_ns / 1e6:.3f} "
              f"| {ci['lower_bound'] / 1e6:.3f} to {ci['upper_bound'] / 1e6:.3f} | {rate} |")


if __name__ == "__main__":
    main()
