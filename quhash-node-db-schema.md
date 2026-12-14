# QuHash node database schema

Rusty Kaspa (RK) orders the UTXO changes from a selected parent to a block or to virtual. QuHash consumes that sequence. A creation appends `+x` and a spend appends `-x`, where `x` hashes the outpoint and UTXO entry. Each UTXO record has one creation and at most one spend.

Each spend inspects up to six events at the head and rotates surviving creations to the tail. The events left in the tail batch at the end of a merge-set transition form one immutable **frame**. An empty batch produces no frame. The pruning point (PP), virtual and retained forks each use a **cursor** to identify their queue within the shared frame store.

Each signature reads `Store(key) -> value`. Each store has its own RocksDB namespace. `()` is a singleton key and `empty` is a zero-byte value.

Hash inputs follow RK's `HasherExtensions`. Use `write_len` for list lengths and `write_u64` for `u64` counters. Both encode eight little-endian bytes (`u64le`). RocksDB key ordinals use big-endian bytes (`u64be`) to preserve sort order.

> Blockquotes explain the design choices in each section.

## 1. New persistent stores

### `FrameData`

```text
FrameData(i: u64be, T: hash48) -> Frame

Frame {
    prev_tail:  hash48
    frame_root: hash48
    events:     Event[]
}
Event { sign: u8, digest: hash48 }
```

- One RocksDB entry holds the entire frame. Its 56-byte key pairs the frame ordinal `i` on this history with the tail hash `T` after the append.
- `events` is a flat list in FIFO order, including any prefix later consumed at the head. Derive the count from `events.len()`. The value occupies `96 + 49 * events.len()` bytes plus the list's length prefix.
- The sign is `0x01` for a creation and `0x00` for a spend.
- Only hashing uses pages. Split the list from index 0 into consecutive groups of 64 events, with a possibly shorter last group. `frame_root` binds the page count, event count and ordered Merkle root of the page hashes.
- `prev_tail` is the tail hash before the append. The new tail hash is `T = H48_QuHashLinkFrame(prev_tail | u64le(events.len()) | frame_root)`.

> **Composite keys.** Two forks can append different frames at the same ordinal. Their tail hashes distinguish them. Each frame supplies its predecessor's key through `(i-1, prev_tail)`.
>
> **One value per frame.** Bounded merge sets let the node cache the entire head frame across transitions. This reduces RocksDB lookups from one per page to one per frame.


### `BlockQueue`

```text
BlockQueue(block_hash: hash32) -> Cursor

Cursor {
    head_hash:   hash48
    tail_hash:   hash48
    length:      u64
    frame_count: u64
    skip:        u64
    next_seq:    u64
}
```

- Store one cursor per retained UTXO-validated block. `head_hash` is the chain state **before** the oldest retained frame. `tail_hash` is the state **after** the newest.
- `frame_count` includes a partially consumed head frame. `skip` counts consumed events in that frame. The active event count is `length = sum(retained event counts) - skip`.
- `next_seq` is the local ordinal of the next frame to append. The oldest ordinal is `first_seq = next_seq - frame_count`. For a nonempty queue, `last_key = (next_seq - 1, tail_hash)` and `skip < oldest.events.len()`. Only an append advances `next_seq`.
- In an empty queue, `length = frame_count = skip = 0` and `head_hash = tail_hash`. That boundary can be non-genesis.

> **Shared frame history.** Two blocks can point into the same head frame at different `skip` offsets. Keeping the frame intact lets either block recover its queue from a 128-byte cursor and the shared frame store.

#### Block header commitment

After applying the block's merge set to its selected parent's queue, hash the resulting cursor into the header's 32-byte `utxo_commitment` field.

```text
utxo_commitment = H32_QuHashRoot(
    0x02 | u64le(64) | head_hash
    | u64le(length) | u64le(frame_count) | u64le(skip)
    | tail_hash
)
```

The hashes use domain-separated BLAKE2b. `0x02` identifies the per-merge-set frame format and `64` is the page size in events. The local ordinal `next_seq` is excluded.

> **Frame count.** In the [QuHash paper](https://arxiv.org/abs/2612.16808), each event contributes one hash-chain link. Here, each link covers a variable-size frame, allowing its pages to be hashed in parallel.
>
> Consequently, the queue length no longer determines the number of links between the head and tail. Committing to `frame_count` preserves this information and allows a syncing node to determine in advance how many frames to request.
>
> Each link additionally commits to the number of events in its frame.

### `ActiveFrame`

```text
ActiveFrame(i: u64be) -> tail_hash: hash48
```

One mapping per ordinal from the PP head through the virtual tail. Each mapping selects the frame on the current history. Keep mappings behind virtual's head for rollback.

> **Forward traversal.** If the head is in frame 41, `head_hash` gives `T40`, but fetching frame 41 requires `T41`. For 56 raw bytes per frame, this index gives the same lookup on either side of the PP. QuHash can advance the head independently of DAG reachability and the timing of fork pruning.

### `RemovalIndex`

```text
RemovalIndex(record_digest: hash48) -> empty
```

Virtual keeps a row for `x` exactly while the queue contains the canceled creation `+x`.

> **Removal index.** Looking up each creation in the UTXO set would require carrying its outpoint through every rotation. The removal index lets the node test the digest directly. A live rotation writes no index entry.

## 2. Removed and modified RK stores

### `UtxoMultisets` (removed)

The post-fork schema drops the per-block MuHash store.

### `VirtualState` (modified)

```text
VirtualState() -> {
    ... existing fields
    queue: Cursor
}
```

In the post-fork record, `queue` replaces `multiset: MuHash`. Applying the virtual merge set to `BlockQueue[ghostdag_data.selected_parent]` yields this cursor and the existing `utxo_diff`. Both can change while the selected parent stays the same.

## 3. Existing RK stores reused as is

```text
PruningUtxosetPosition()       -> block_hash: hash32
PruningUtxoset(key: UtxoKey)   -> UtxoEntry
VirtualUtxoset(key: UtxoKey)   -> UtxoEntry
UtxoDiffs(block_hash: hash32)  -> UtxoDiff
```

RK advances `PruningUtxosetPosition` atomically with each diff applied to `PruningUtxoset`. The corresponding cursor is `PP = BlockQueue[PruningUtxosetPosition()]`, including during recovery.

## 4. Pruning-point sync

### `ImportIndex` (temporary)

```text
ImportIndex(record_digest: hash48) -> ImportStatus
ImportStatus = SeenSpend | ExpectedLive
```

`SeenSpend` means the receiver has seen `-x` and is looking for the earlier `+x`. `ExpectedLive` means the receiver is waiting for the full UTXO record.

### Serve

Pin one RocksDB snapshot at the stable PP. Send the cursor opening, then the frames from tail to head. Start at `last_key`, send each frame's events in reverse order and follow `(i-1, prev_tail)` while another frame remains. Include the skipped prefix of the oldest frame. Then stream `PruningUtxoset` in native key order from the same snapshot.

> **Two sync streams.** The receiver sees each spend before its matching creation and can identify the live digests in one queue pass. Its temporary index lets the serving node scan the UTXO store sequentially, avoiding a random lookup for each live coin.

### Receive the queue

Check the cursor opening against the trusted header. Stage the import in a fresh namespace. For `F` frames, assign ordinals `F-1 .. 0` and set `next_seq = F`. Restore FIFO order for hashing and storage. Verify each frame against the expected tail and populate `FrameData` and `ActiveFrame`.

Process active events from tail to head. Include the oldest frame's skipped prefix in its hash and exclude it from index construction.

- On `-x`, set `ImportIndex[x] = SeenSpend`.
- On `+x` with `ImportIndex[x] = SeenSpend`, delete that row and insert `x` into `RemovalIndex`.
- On `+x` with no row, set `ImportIndex[x] = ExpectedLive`.

Check the final `head_hash`, all counts and `skip`. Any remaining `SeenSpend` rows correspond to creations that already left the queue.

### Receive the UTXOs

For each record, hash its outpoint and entry to obtain `x`. Require `ImportIndex[x] = ExpectedLive`, delete that row and store the record in `PruningUtxoset`. Reject duplicate outpoints. Track the number of `ExpectedLive` rows and require zero at end of stream.

Install the verified PP state and discard `ImportIndex`, including any remaining `SeenSpend` rows. Initialize `VirtualUtxoset` from the PP UTXOs. Virtual adopts the populated `RemovalIndex` and `ActiveFrame` in place, then applies its merge-set transition.

## 5. Queue updates and rollback

### Applying one transition

- **Append events.** Append `+x` on creation. On spend, append `-x`, insert `x` into `RemovalIndex` and fix the inspection count at `min(6, length)` using the length after the append.
- **Inspect the head.** Read `(first_seq, ActiveFrame[first_seq])` at offset `skip`. Cache the frame while it remains at the head. For a marked `+x`, erase the marker and discard the event. Rotate an unmarked `+x` to the tail. Discard `-x` without editing the index.
- **Move the cursor.** Increment `skip` per pop from a stored frame. On exhausting it, set `head_hash` to its ending hash, decrement `frame_count` and reset `skip` to zero. If the old queue runs out, finish the inspections on the pending tail batch.
- **Seal the tail.** For a nonempty remaining batch, use `i = parent_cursor.next_seq`, compute `T` from the previous tail and write the frame at `(i,T)`. Install `ActiveFrame[i] = T` when this history becomes active.

### Reversing one transition

```text
parent P   [ C consumed ][ S retained ]
child  Q                 [ S retained ][ A appended ]
```

- `A` contains the appends that survived the transition. If `Q.next_seq = P.next_seq + 1`, read `FrameData[P.next_seq, Q.tail_hash].events`. Otherwise `A` is empty.
- `S` consists of the parent events still at their original positions. Compute `len(S) = Q.length - len(A)` without scanning them.
- `C` is the first `P.length - len(S)` events of `P`. Start at offset `P.skip` in frame `P.first_seq` and follow `ActiveFrame` across frame boundaries.

To restore the parent's `RemovalIndex`, first erase `x` for every `-x` in `A`, ignoring absent keys. Then restore the markers lost when the head advanced.

- **If `S` is nonempty**, for each `+x` in `C`, insert `x` only if neither sign of `x` appears in `A`. A surviving parent event prevented the head from reaching any new append. Thus a rotation left `+x` in `A`, a new spend left `-x` there, and absence of both means `x` was already canceled in `P`.
- **If `S` is empty**, the head may have consumed newly appended events too. The first step cleared every child marker. Since `C` is the entire parent queue, insert exactly the digests with both `+x` and `-x` in `C`.

Use temporary hash sets for the sign checks. Matching takes expected `O(len(C) + len(A))` work. The same rule applies to the virtual transition.

> **Rollback.** A block can discard a creation spent many blocks earlier. Its UTXO diff omits that earlier spend, yet rollback must restore the marker. The retained frames supply the evidence on demand, saving a separate undo record per block.

### Reorgs and pruning

- **Reorg.** Undo virtual, then detach blocks back to the common ancestor. For each step, reverse `RemovalIndex` as above, undo the UTXO diff and restore the parent cursor. Ignore mappings at or beyond the restored `next_seq`. Replay the new path and virtual, overwriting those mappings as frames are appended. Publish each visible state atomically.
- **Prune.** As the PP advances, retire mappings below the new PP's `first_seq`. Reclaim a frame by its exact key `(i,T)` once no retained history or snapshot needs it.
