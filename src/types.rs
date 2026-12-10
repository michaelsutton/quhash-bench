use kaspa_consensus_core::tx::{TransactionOutpoint, UtxoEntry};

pub type Record = (TransactionOutpoint, UtxoEntry);

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct Group {
    pub removes: Vec<TransactionOutpoint>,
    pub adds: Vec<Record>,
    pub candidates: u64,
    pub accepted: u64,
    pub mass: u64,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct Transition {
    pub groups: Vec<Group>,
    pub elapsed_ns: u64,
}

#[derive(Default)]
pub struct ResolvedGroup {
    pub removed: Vec<Record>,
    pub added: Vec<Record>,
}
