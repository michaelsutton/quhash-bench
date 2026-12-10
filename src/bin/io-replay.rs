use anyhow::Result;
use clap::Parser;
use quhash_bench::io_replay::{IoReplay, run};

fn main() -> Result<()> {
    run(IoReplay::parse())
}
