# Evaluating QuHash for UTXO Set Commitments

This repository accompanies the [performance report (PDF)](report/quhash-in-practice/quhash-performance.pdf). It compares the CPU cost of QuHash and Kaspa's MuHash, then measures how both perform when they update a RocksDB UTXO set. The storage experiment also includes an optimized 32-way dense Merkle tree and a store-only control.

## Build the report

The measurements are included. Building the two figures and the PDF requires Python 3.10 or later, Matplotlib 3.6 or later, and a TeX distribution with pdfLaTeX and latexmk.

```sh
python -m pip install "matplotlib>=3.6"
cd report/quhash-in-practice
python resident_ladder_plot.py
python paper_plots.py
latexmk -pdf -interaction=nonstopmode -halt-on-error -outdir=build main.tex
```

The report is written to `report/quhash-in-practice/build/main.pdf`. Each figure, counter and supplementary measurement has an entry in the [data guide](report/quhash-in-practice/README.md).

## Run the benchmarks

The crate imports MuHash, consensus types and database wrappers from Rusty Kaspa. For a fresh setup, place the checkouts at `lab/rusty-kaspa` and `lab/work/quhash-bench`. The Cargo paths resolve the dependency at `../../rusty-kaspa` from this repository. From `lab/`:

```sh
git clone https://github.com/kaspanet/rusty-kaspa.git rusty-kaspa
git -C rusty-kaspa checkout --detach 68cf8a51ff7c39a82b85d85c85eb818a51c2b6d1
cd work/quhash-bench
cargo test --locked --lib --features resident-kernel,page-reuse,parallel-frames
```

Use a Rust toolchain with Cargo, a C++ compiler and libclang for RocksDB. The Windows resident runs used Rust 1.97.1 and the MSVC toolchain. On Windows, set `LIBCLANG_PATH` to the LLVM `bin` directory if bindgen cannot locate libclang.

| Experiment | Workload and procedure |
| --- | --- |
| Resident CPU cost and digest width | Figure 1 measures elapsed time and process CPU work at one, two, four and eight workers. A separate two-million-output replay measures the effect of digest width on database writes. [CPU instructions](report/quhash-in-practice/CPU.md) |
| Sustained throughput | Figure 2 measures a complete replay starting from 50 million outputs, including the final database drain. The archive also covers alternative page storage and head-scan policies. [Linux instructions](report/quhash-in-practice/THROUGHPUT.md) |

The saved [Simpa trace](calibration/README.md) supplies merge-set sizes, mutation counts and timing. The benchmark generates UTXO records and chooses spends from its live set. It measures forward commitment updates, excluding transaction validation and reorganization.
