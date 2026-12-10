# Reproduce the CPU and digest-width measurements

Run these commands from the repository root after the [benchmark setup](../../README.md). Figure 1 was measured on Windows with Rust 1.97.1. The scripts use Python 3.10 or later. Generating the figure also requires Matplotlib.

## Figure 1 and the phase measurements

The Windows driver builds three release-mode Criterion executables before timing. It uses four independent processes per commitment and worker count, in counterbalanced order. Each timed iteration applies 45 merge sets containing 198,596 UTXO changes with the inputs already in memory. Elapsed time measures the duration of the updates. Total CPU time includes user and kernel time from all process threads, measured with Windows GetProcessTimes.

```sh
python tools/run_resident_ladder.py
python tools/profile_resident_width.py
python report/quhash-in-practice/resident_ladder_plot.py --samples target/reproduction/windows-resident-ladder/samples.csv --summary target/reproduction/windows-resident-ladder/summary.csv --figure target/reproduction/windows-resident-ladder/figure-1.pdf
```

The default output directory is `target/reproduction/windows-resident-ladder/`. Both measurement commands accept `--out PATH`. Rerunning the ladder in the same directory resumes verified cases when the manifest, binaries and settings match. The phase measurements run after the ladder and check the workload and roots against its audits. The [published samples and manifest](../../results/windows-resident-ladder/) are sufficient to rebuild Figure 1 on any platform.

## Digest width with RocksDB

```sh
python tools/run_digest_width.py target/reproduction/windows-digest-width
```

This driver prepares two-million-output fixtures, times 16 merge sets, then repeats the measurements in reverse order. The report uses the eight-worker full-update rows for BLAKE2b with 32- and 48-byte digests. The two passes share a verified input trace and final UTXO set. Use a fresh output directory for a new experiment. The [published summary](../../results/windows-digest-width/summary.csv) gives the mean and range for each setting. Its [manifest](../../results/windows-digest-width/manifest.json) records the executable hashes and that the original run used a modified working tree.
