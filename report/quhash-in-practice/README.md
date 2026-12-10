# Report and measurement sources

The [report (PDF)](quhash-performance.pdf) is built from the archived measurements using the [commands in the repository README](../../README.md#build-the-report).

| Report result | Data and code |
| --- | --- |
| Figure 1, elapsed time and CPU work | [640 Criterion samples](../../results/windows-resident-ladder/samples.csv), [native timing and fixture audits](../../results/windows-resident-ladder/audits.json.gz), [host and run order](../../results/windows-resident-ladder/manifest.json), [figure script](resident_ladder_plot.py) |
| Section 2, phase timings at eight workers | [Timing breakdown by run and digest width](../../results/windows-resident-ladder/width-phases.csv) |
| Figure 2, sustained throughput | [First-pass throughput table](../../results/linux-throughput-patterns-50m-pass1/throughput-matrix.csv), [RocksDB counters](../../results/linux-throughput-patterns-50m-pass1/r01-uniform/counters.csv), [dense tree parent hashes](../../results/linux-throughput-patterns-50m-pass1/r01-uniform/r01-lowio-dense-32-leaf-cache/case.json), [figure script](paper_plots.py) |
| Section 3, digest width with RocksDB | [Two passes of the two-million-output replay](../../results/windows-digest-width/runs.csv), [summary](../../results/windows-digest-width/summary.csv) |
| Section 3, page reuse and adaptive head scans | [Three spending patterns, seven implementations and run-level evidence](../../results/linux-throughput-patterns-50m-pass1/NOTES.md) |

Figure 1 reports medians over four processes per configuration. Figure 2 reports one uniform-spending replay per implementation. The three spending patterns share the same arrival counts and timestamps. The [CPU procedure](CPU.md) and [throughput procedure](THROUGHPUT.md) describe how to rerun the experiments.
