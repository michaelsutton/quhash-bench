use std::{
    collections::HashSet,
    fs::File,
    io::{BufWriter, Write},
    path::PathBuf,
};

use anyhow::{Context, Result, ensure};
use clap::Parser;
use kaspa_consensus_core::{
    acceptance_data::AcceptanceData,
    tx::{Transaction, TransactionOutpoint},
};
use kaspa_database::registry::DatabaseStorePrefixes as Prefix;
use kaspa_hashes::{HASH_SIZE, Hash};
use rocksdb::{
    DBWithThreadMode, Direction, IteratorMode, MultiThreaded, Options, PrefixRange, ReadOptions,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

type Db = DBWithThreadMode<MultiThreaded>;

#[derive(Parser)]
#[command(
    about = "Extract accepted selected-chain transition counts from a closed, archival simpa database"
)]
struct Args {
    #[arg(long)]
    db: PathBuf,
    #[arg(long)]
    output: PathBuf,
    /// Skip early selected-chain transitions while preserving the elapsed time of the first emitted transition.
    #[arg(long, default_value_t = 0)]
    skip: u64,
}

#[derive(Deserialize)]
struct CompactHeader {
    _daa_score: u64,
    timestamp: u64,
    _bits: u32,
    _blue_score: u64,
}

#[derive(Serialize)]
struct Trace {
    transitions: Vec<Transition>,
}

#[derive(Serialize)]
struct Transition {
    chain_index: u64,
    block_hash: Hash,
    timestamp_ms: u64,
    elapsed_ns: u64,
    net_adds: u64,
    net_removes: u64,
    groups: Vec<Group>,
}

#[derive(Serialize)]
struct Group {
    source_hash: Hash,
    candidates: u64,
    accepted: u64,
    removes: u64,
    adds: u64,
    coinbase_adds: u64,
    mass: Option<u64>,
}

fn decode<T: DeserializeOwned>(db: &Db, prefix: Prefix, hash: Hash) -> Result<T> {
    let mut key = [0; HASH_SIZE + 1];
    key[0] = prefix as u8;
    key[1..].copy_from_slice(hash.as_slice());
    let bytes = db.get_pinned(key)?.with_context(|| {
        format!("missing {prefix:?} row for {hash}; use a closed archival simpa DB")
    })?;
    bincode::deserialize(&bytes).with_context(|| format!("decoding {prefix:?} row for {hash}"))
}

fn read_chain(db: &Db) -> Result<Vec<(u64, Hash)>> {
    let mut options = ReadOptions::default();
    let prefix = [Prefix::ChainHashByIndex as u8];
    options.set_iterate_range(PrefixRange(prefix));
    let mut chain: Vec<(u64, Hash)> = Vec::new();
    for kv in db.iterator_opt(IteratorMode::From(&prefix, Direction::Forward), options) {
        let (key, block_hash) = kv?;
        ensure!(
            key.starts_with(&prefix),
            "selected-chain scan escaped its prefix"
        );
        let index = u64::from_le_bytes(
            key[1..]
                .try_into()
                .context("malformed selected-chain index")?,
        );
        chain.push((
            index,
            bincode::deserialize(&block_hash).context("malformed selected-chain block hash")?,
        ));
    }
    // The DB keys encode indices little-endian. Re-establish chain order.
    chain.sort_unstable_by_key(|&(index, _)| index);
    ensure!(
        chain.len() >= 2
            && chain
                .iter()
                .enumerate()
                .all(|(i, (index, _))| *index == i as u64),
        "expected a complete, unpruned selected chain starting at genesis"
    );
    Ok(chain)
}

fn read_transition(
    db: &Db,
    chain_index: u64,
    block_hash: Hash,
    timestamp_ms: u64,
    elapsed_ns: u64,
) -> Result<Transition> {
    // AcceptanceDataEntry and BlockBody are serde newtypes over Arc<Vec<_>>.
    // Their binary encodings equal the corresponding Vec<_> encodings.
    let accepted: AcceptanceData = decode(db, Prefix::AcceptanceData, block_hash)?;
    ensure!(
        !accepted.is_empty(),
        "missing source blocks at selected-chain index {chain_index}"
    );
    let mut net_outputs = HashSet::new();
    let mut net_removes = 0;
    let mut groups = Vec::with_capacity(accepted.len());
    for source in accepted {
        let body: Vec<Transaction> = decode(db, Prefix::BlockTransactions, source.block_hash)?;
        let mut group = Group {
            source_hash: source.block_hash,
            candidates: body.iter().filter(|tx| !tx.is_coinbase()).count() as u64,
            accepted: 0,
            removes: 0,
            adds: 0,
            coinbase_adds: 0,
            mass: None,
        };
        for accepted_tx in source.accepted_transactions {
            let tx = body
                .get(accepted_tx.index_within_block as usize)
                .with_context(|| {
                    format!("out-of-range accepted transaction in {}", source.block_hash)
                })?;
            ensure!(
                tx.id() == accepted_tx.transaction_id,
                "accepted transaction ID differs from the source body"
            );
            if tx.is_coinbase() {
                group.coinbase_adds += tx.outputs.len() as u64;
            } else {
                group.accepted += 1;
            }
            group.removes += tx.inputs.len() as u64;
            group.adds += tx.outputs.len() as u64;
            for input in &tx.inputs {
                if !net_outputs.remove(&input.previous_outpoint) {
                    net_removes += 1;
                }
            }
            for (index, _) in tx.outputs.iter().enumerate() {
                let index = u32::try_from(index).context("UTXO index overflow")?;
                ensure!(
                    net_outputs.insert(TransactionOutpoint::new(tx.id(), index)),
                    "duplicate UTXO in accepted transition"
                );
            }
        }
        groups.push(group);
    }
    Ok(Transition {
        chain_index,
        block_hash,
        timestamp_ms,
        elapsed_ns,
        net_adds: net_outputs.len() as u64,
        net_removes,
        groups,
    })
}

fn main() -> Result<()> {
    let args = Args::parse();
    let db = Db::open_for_read_only(&Options::default(), &args.db, false)
        .with_context(|| format!("opening simpa DB {}", args.db.display()))?;
    let chain = read_chain(&db)?;
    let mut previous_ms =
        decode::<CompactHeader>(&db, Prefix::HeadersCompact, chain[0].1)?.timestamp;
    let mut trace = Trace {
        transitions: Vec::new(),
    };
    for (index, block_hash) in chain.into_iter().skip(1) {
        let timestamp = decode::<CompactHeader>(&db, Prefix::HeadersCompact, block_hash)?.timestamp;
        let elapsed_ns = timestamp
            .checked_sub(previous_ms)
            .context("simpa timestamps moved backward on the selected chain")?
            .checked_mul(1_000_000)
            .context("simpa elapsed nanoseconds overflow")?;
        previous_ms = timestamp;
        if index > args.skip {
            trace.transitions.push(read_transition(
                &db, index, block_hash, timestamp, elapsed_ns,
            )?);
        }
    }
    ensure!(
        !trace.transitions.is_empty(),
        "no selected-chain transitions left after --skip"
    );
    let mut out = BufWriter::new(
        File::create_new(&args.output)
            .with_context(|| format!("creating {}", args.output.display()))?,
    );
    serde_json::to_writer(&mut out, &trace)?;
    writeln!(out)?;
    out.flush()?;
    eprintln!(
        "Exported {} selected-chain transitions",
        trace.transitions.len()
    );
    Ok(())
}
