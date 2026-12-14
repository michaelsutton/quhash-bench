# MuHash to QuHash migration

Switching from MuHash to QuHash in a single block would require reading all `n` live UTXOs and building the entire queue. Performing this `O(n)` work at hard fork activation would stall block validation.

We propose a gradual migration. MuHash continues to cover the full UTXO set while QuHash incorporates a batch of UTXOs at each merge-set transition. During migration, each block header commits to both accumulators and the migration cursor. Once the scan reaches the end, QuHash replaces MuHash. The [final section](#alternatives-considered) explains why we ruled out other approaches.

Nodes scan the live UTXO set in lexicographic order of outpoint keys. A **migration cursor** `c` marks the last key reached. Each transition first advances the cursor over the selected parent's UTXO set, then applies merge-set changes at or below the new cursor to QuHash.

`S` is the activation DAA score. `b > 0` is the migration budget in UTXOs per merge-set transition. Both are consensus parameters.

## Split

Let `k` be the outpoint key and `x` the UTXO record digest. Rusty Kaspa (RK) encodes `k` as the txid followed by the little-endian output index. Trim trailing zero bytes from the index, retaining at least one byte.

**MuHash covers the full UTXO set. QuHash covers exactly the live prefix `k <= c`.**

Inherit state from the selected parent. The cursor is an inclusive key boundary and remains valid if its UTXO is spent.

At the first transition with `DAA >= S`, initialize QuHash before advancing the cursor. Start with `c = −∞`, an empty queue and an empty `RemovalIndex`. Set all [queue counters](quhash-node-db-schema.md#blockqueue) to zero and both endpoint hashes to `H48_QuHashInit(0x02 | u64le(64))`.

## Merge-set transition

Determine transaction acceptance first, keeping the selected parent's UTXO view available for the scan. Let `a` count all accepted outputs on both sides of the cursor, including the selected parent's coinbase outputs and outputs spent within the same merge set.

1. **Advance.** Read the first `b + a` live records strictly above `c` in the **selected parent's UTXO view**, or all remaining records if fewer. Append one `+x` per record in ascending key order. Set `c` to the last key taken, or to `+∞` if the scan exhausts the view, including an exact fit.
2. **Apply the merge set.** Update the full UTXO set and MuHash as usual. For QuHash, use the **new** `c` throughout. Process accepted transactions in consensus order, inputs before outputs, each in transaction order.

   | Event | `k <= c` | `k > c` |
   |---|---|---|
   | Create | Append `+x` | No queue action |
   | Spend | Append `−x`, insert `x` into `RemovalIndex`, then [inspect the head](quhash-node-db-schema.md#applying-one-transition) `min(6, length after append)` times | No queue action |

3. **Seal once.** Migrated creations, ordinary events and rotations share the same [QuHash frame](quhash-node-db-schema.md#framedata).

If `R` records were above the old cursor, then `R' <= max(0, R − b)`. Either the scan reaches `+∞`, or it migrates `b + a` records and at most `a` new outputs land above the new cursor.

## Header commitment

Let `M` be the full MuHash digest and `Q` the [QuHash root](quhash-node-db-schema.md#block-header-commitment). Both are 32 bytes. Encode `c` as the boundary key bytes.

```text
Before S       M
Migrating      H32_QuHashMigration(M | Q | c)
Complete       Q
```

The first block to reach `+∞` commits to `Q` immediately. Its selected-chain descendants use ordinary QuHash.

## State retention and rollback

Completion is local to each branch. Keep each retained block's phase and the state needed to resume it.

| Phase | State |
|---|---|
| Before `S` | MuHash accumulator |
| Migrating | MuHash accumulator, queue cursor and migration cursor `c` |
| Complete | Queue cursor |

Keep the incremental MuHash state in `UtxoMultisets` for blocks that still need it, including a migrating pruning point. The digest `M` alone cannot resume updates.

On rollback, restore the selected parent's phase and state. To [reverse the activation transition](quhash-node-db-schema.md#reversing-one-transition), use the initial empty queue as the parent queue, then discard the migration state.

Virtual applies the same rules at its own DAA score and stores the result in `VirtualState`. On every recomputation, [undo the previous virtual transition](quhash-node-db-schema.md#reorgs-and-pruning) and start from the current selected parent's state, even if that parent is unchanged.

## Pruning-point sync

Before `S`, use ordinary MuHash sync. At or above `S`, the peer must claim either `Migrating` or `Complete`. Verify the [header commitment](#header-commitment) for the claimed phase. For `Complete`, use [ordinary QuHash sync](quhash-node-db-schema.md#4-pruning-point-sync).

For a migrating pruning point, verify `(M, Q, c)` with finite `c` against the header. Import the queue against `Q`. Stream all UTXOs into MuHash, rejecting duplicate outpoints throughout. Consume an `ExpectedLive` entry exactly for keys `<= c`. Require the digest to equal `M` and all `ExpectedLive` entries to be consumed. Install both accumulators and resume from `c`.

## Iterating the selected parent's UTXO view

RK derives this view from virtual's RocksDB UTXO set and the accumulated diff up to the selected parent. During migration, maintain a `BTreeSet` of the diff's added keys in `UtxoKey` byte order. Both diff maps remain hash maps.

Merge the RocksDB iterator and the ordered additions strictly above `c`. Suppress removed database entries and give additions precedence on equal keys. Peek one more live record after `b + a` to detect exhaustion.

> **Seek boundary.** The cursor key may be absent from RocksDB. Seek to `c` and skip the first row only if its key equals `c`.

## Alternatives considered

- **Build the queue at activation.** Validating the activation block would require scanning the entire UTXO set.
- **Prepare from an earlier snapshot.** Nodes must preserve a consistent view at an agreed block and replay the transitions that accumulate during the scan.
- **Fix a second DAA score for completion.** Meeting a deadline requires a bound on the initial backlog. Switching on exhaustion lets us choose `b` independently of the UTXO set size.
- **Commit only to MuHash during migration.** A syncing node could verify the live set but could not authenticate the queue order or cursor needed to reproduce future commitments.
- **Keep MuHash only for the suffix.** This saves updates behind the cursor but adds a MuHash removal for each existing UTXO the cursor passes. Full MuHash preserves RK's parallel update and import logic.
