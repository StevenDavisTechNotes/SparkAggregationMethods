//! Benchmark runner for the Rust implementations of the six-field aggregation challenges.
//!
//! usage (from the `rust` directory): cargo run --release -- --num-runs 1

mod common;
mod vanilla;

use clap::Parser;
use log::info;

#[derive(Parser)]
#[command(about = "Runs the Rust vanilla strategies and logs their timings")]
struct Cli {
    /// Number of times to run each strategy at each size.
    #[arg(long, default_value_t = 1)]
    num_runs: usize,
    /// Seed for shuffling the run order.
    #[arg(long)]
    random_seed: Option<u64>,
    /// Run in itinerary order instead of shuffled.
    #[arg(long)]
    no_shuffle: bool,
    /// Data size codes such as 3_3_1k; default is all.
    #[arg(long, num_args = 1..)]
    sizes: Vec<String>,
    /// Strategy names; default is all.
    #[arg(long, num_args = 1..)]
    strategies: Vec<String>,
    /// Threads for the parallel strategies; default is the number of logical CPUs.
    #[arg(long)]
    parallelism: Option<usize>,
}

fn main() -> anyhow::Result<()> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let cli = Cli::parse();
    let parallelism = match cli.parallelism {
        Some(threads) => threads,
        None => std::thread::available_parallelism()?.get(),
    };
    vanilla::runner::main(vanilla::runner::Arguments {
        num_runs: cli.num_runs,
        random_seed: cli.random_seed,
        shuffle: !cli.no_shuffle,
        sizes: cli.sizes,
        strategies: cli.strategies,
        parallelism,
    })?;
    info!("Done!");
    Ok(())
}
