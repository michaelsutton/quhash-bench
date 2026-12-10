# Replay trace

[simpa-1s.json](simpa-1s.json) contains the 45 consecutive selected-chain transitions used in the report. It records source groups, accepted input and output counts, and simulated timestamps. The benchmark repeats the trace for longer runs and generates the UTXO population separately.

The source was a Simpa 2.0.1 testnet-11 simulation at 10 blocks/s with a one-second broadcast delay, a single virtual miner, GHOSTDAG K=124 and a target of 200 regular transactions per source block. Selected-chain indices 31 through 75 cover 48.849 simulated seconds and 495 source groups. Together they contribute 101,445 creations and 97,151 spends. The reported peak of 7,614 changes is counted in a one-second window of simulated time.

The archived trace is the reproducible input. Simpa uses fresh randomness, and the simulator binary's build revision was unavailable. Its SHA-256 was `e7c877a57ac7b3c7a9bce1e71f28cdcff4e4e01c0bd55a008ba5088e5f35663d`. The exported trace SHA-256 is `1785d3cc0a418c56c00ab6b22f6772a67a06aa5bac004bf7990c6aa0282c1fb1`.

The [extractor](../tools/simpa_trace.rs) reads the simulator database. Given the original database, the export command is:

```sh
cargo run --release --features simpa-calibration --bin simpa-trace -- --db /path/to/simulator-db --skip 30 --output trace.json
```
