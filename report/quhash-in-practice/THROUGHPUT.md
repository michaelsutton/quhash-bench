# Reproduce the Linux throughput measurements

Figure 2 uses the first four uniform-spending runs in the [published matrix](../../results/linux-throughput-patterns-50m-pass1/throughput-matrix.csv). They process the same 7,943,840 UTXO changes. Throughput includes the final WAL sync, flush and compaction drain. There was one observation per implementation and spending pattern.

## Build the measured implementation

Run these commands in Bash from the repository root, after setting up the pinned Rusty Kaspa dependency as described in the [repository README](../../README.md). The 50M runs preceded the resident CPU experiment and used an earlier queue implementation. The [source snapshot](source/io-replay-ecc3a79.tar.gz) contains the measured Rust crate, including the adaptive variants. Extract it into a new sibling directory so its relative Cargo paths resolve to the same Rusty Kaspa checkout. The runner checks its source fingerprint against the original Linux manifest.

```bash
set -euo pipefail
src="$(dirname "$PWD")/quhash-50m-source"
mkdir "$src"
tar -xzf report/quhash-in-practice/source/io-replay-ecc3a79.tar.gz -C "$src"
cargo build --manifest-path "$src/Cargo.toml" --locked --release \
  --features parallel-frames,page-reuse,adaptive-cleanup --bin io-replay \
  --target-dir target/throughput-build
exe="$PWD/target/throughput-build/release/io-replay"
archive="$PWD/results/linux-throughput-patterns-50m-pass1"
```

## Run Figure 2

Use a quiet Linux host with Python 3.11 or later and a local block device for `scratch`. The runner samples Linux block-device counters and records the device, filesystem and host in its manifest. Each case builds a fresh 50-million-output database, applies 23,175 untimed merge sets, times the next 1,800 and verifies the reopened state. The four cases run sequentially. Repeating the command with `--resume` continues an interrupted run.

```bash
python3 tools/run_storage_io.py --out target/figure-2 --scratch scratch \
  --binary "$exe" --measured-source "$src" --trace "$archive/traces/uniform.json" \
  --presets lowio --schemes store muhash dense-32-leaf-cache page-merge \
  --warmup 23175 --require-seed-sweep --reference "$archive/r01-uniform"
```

`target/figure-2/summary.json` records the phase timings and write counters. For each scheme, divide the total changes by the elapsed seconds through `drain_end`. The reference check compares workload and state fingerprints, warmup and final roots, configuration and source identity. Timing and device traffic depend on the host.

## Repeat all 21 first-pass runs

To also reproduce the page-reuse and adaptive results in the text, use the frozen run order and all three archived traces. This includes the four Figure 2 cases. Start with a new panel directory.

```bash
panel=target/throughput-50m
mkdir "$panel"
cp -r "$archive/matrix-plan.json" "$archive/traces" "$panel/"
python3 tools/run_workload_matrix.py --out "$panel" --resume --scratch scratch \
  --binary "$exe" --measured-source "$src"
for dataset in uniform young-churn spend-wave; do
  python3 tools/run_storage_io.py --out "$panel/r01-$dataset" --verify \
    --reference "$archive/r01-$dataset"
done
```

The runner writes `throughput-matrix.csv` with foreground and drained rates, logical and device writes, queue inspections and rotations. To independently rebuild that CSV from the published raw cases without running the benchmark, verify a copy of the archive.

```bash
mkdir -p target
cp -r "$archive" target/throughput-archive-check
python3 tools/run_workload_matrix.py --out target/throughput-archive-check --verify
cmp "$archive/throughput-matrix.csv" target/throughput-archive-check/throughput-matrix.csv
```
