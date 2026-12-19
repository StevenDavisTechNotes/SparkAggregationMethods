//! Benchmark runner for the Rust implementations of the six-field aggregation challenges.
//!
//! usage (from the `rust` directory): cargo run --release -- --num-runs 1
//!                                    cargo run --release -- --target-num-samples 3
//!                                    cargo run --release -- --target-num-samples 3 --planning-only

mod common;
mod vanilla;

use clap::Parser;
use log::info;

#[derive(Parser)]
#[command(about = "Runs the Rust vanilla strategies and logs their timings")]
struct Cli {
    /// Number of times to run each strategy at each size (default 1).
    #[arg(long, conflicts_with = "target_num_samples")]
    num_runs: Option<usize>,
    /// Run only what is missing so that every strategy and size has at least this many timings in the run log.
    #[arg(long)]
    target_num_samples: Option<usize>,
    /// Print the planned (strategy, size) steps; run and record nothing.
    #[arg(long)]
    planning_only: bool,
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
    let run_count = match cli.target_num_samples {
        Some(target) => vanilla::runner::RunCount::AtLeast(target),
        None => vanilla::runner::RunCount::Exactly(cli.num_runs.unwrap_or(1)),
    };
    vanilla::runner::main(vanilla::runner::Arguments {
        run_count,
        random_seed: cli.random_seed,
        shuffle: !cli.no_shuffle,
        sizes: cli.sizes,
        strategies: cli.strategies,
        parallelism,
        planning_only: cli.planning_only,
    })?;
    info!("Done!");
    Ok(())
}
