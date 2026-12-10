# Linux throughput measurements

The report uses the uniform-spending run in Figure 2. The full archive contains one measured replay for each of seven implementations under three spending policies. The additional policies support the discussion of page reuse and adaptive queue scans. Each configuration was measured once, so the archive gives no estimate of run-to-run variation.

## Workload and timing

Each replay started with 50 million live outputs. It applied 23,175 merge sets before measurement and then timed 1,800 merge sets containing 4,057,800 creations and 3,886,040 spends. Drained throughput divides those 7,943,840 changes by elapsed time through the final WAL sync, flush and completion of pending compaction. The busiest simulated second contained 7,614 changes. All configurations used eight Rayon workers, eight RocksDB background threads and the low-I/O preset on an Intel Core Ultra 9 285 with a Samsung 9100 PRO 4 TB SSD. Device counters cover the shared drive.

Each spending policy uses the same simulated arrival times and counts. Within a policy, every implementation replayed identical UTXO changes and reached the same UTXO state. All twelve queue runs scanned through the entire seeded queue before measurement. Commitments with the same logical queue and different physical page layouts produced identical roots.

## Data files

- [Throughput matrix](throughput-matrix.csv) gives the rates, queue work, peak demand and write volume for all 21 runs. The [schedule](matrix-plan.json) records their order and the checksums of the three [input traces](traces/).
- Each policy has a manifest with settings, a summary with workload fingerprints and roots, and RocksDB and device counters. Each case records the raw measurements at the start, end of foreground updates and end of drain. See the [uniform](r01-uniform/), [young-output](r01-young-churn/) and [old-output](r01-spend-wave/) runs.
- For the storage discussion, use `logical.write_batch_bytes` and `dense_32.hashed_ancestors` in the [uniform dense-tree case](r01-uniform/r01-lowio-dense-32-leaf-cache/case.json). Use the `total` rows for `rocksdb.flush.write.bytes` in the [uniform counters](r01-uniform/counters.csv).

In all six comparisons at fixed spending and cleanup policy, page reuse reduced bytes submitted to RocksDB and increased elapsed time through drain by 2.9–17.9%. Relative to the fixed six inspections, adaptive scans raised throughput by 4.7% on old-output spends and reduced it by 48% on uniform spends.

The archive uses repository-relative paths and a common host label. The manifests retain the measured storage device and filesystem type. Timing observations, source and executable checksums, counters, roots and run order are as recorded.
