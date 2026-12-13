//! CLI-driven runner: load data, time each strategy, verify the answer, log the result.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use log::info;
use rand::SeedableRng;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use serde_json::{Map, Value, json};

use super::{CHALLENGE, ENGINE, INTERFACE, LANGUAGE, VanillaStrategy, registry};
use crate::common::{
    DATA_SIZES, DataPoints, DataSize, ELAPSED_TIME_COLUMN_NAME, REGRESSOR_COLUMN_NAME, TESTING_YEAR,
    VanillaGroupResult, load_source_data, load_vanilla_answer, result_file_path, testing_environment,
};

pub struct Arguments {
    pub num_runs: usize,
    pub random_seed: Option<u64>,
    pub shuffle: bool,
    pub sizes: Vec<String>,
    pub strategies: Vec<String>,
    pub parallelism: usize,
}

fn run_log_file_name() -> String {
    format!("{CHALLENGE}_{LANGUAGE}_{ENGINE}_runs.csv")
}

fn registration_file_path() -> std::path::PathBuf {
    Path::new("results")
        .join(TESTING_YEAR.to_string())
        .join("challenge_strategy_registration.json")
}

/// Merges this engine's strategies into results/<year>/challenge_strategy_registration.json,
/// keeping the result files that other environments registered.
fn update_challenge_registration(strategies: &[VanillaStrategy]) -> Result<()> {
    let path = registration_file_path();
    let mut root: Map<String, Value> = if path.exists() {
        serde_json::from_str(&fs::read_to_string(&path)?)?
    } else {
        Map::new()
    };
    let engines = root.entry(LANGUAGE).or_insert_with(|| json!({}));
    let challenges = engines
        .as_object_mut()
        .context("registration language entry is not an object")?
        .entry(ENGINE)
        .or_insert_with(|| json!({}));
    let challenges = challenges
        .as_object_mut()
        .context("registration engine entry is not an object")?;

    let mut result_file_paths = challenges
        .get(CHALLENGE)
        .and_then(|c| c.get("result_file_path"))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    result_file_paths.insert(
        testing_environment()?.to_string(),
        json!(
            result_file_path(&run_log_file_name())?
                .to_string_lossy()
                .replace('\\', "/")
        ),
    );
    challenges.insert(CHALLENGE.to_string(), json!({ "result_file_path": result_file_paths }));
    let entry = challenges
        .get_mut(CHALLENGE)
        .and_then(Value::as_object_mut)
        .expect("just inserted");
    entry.insert("regressor_column_name".into(), json!(REGRESSOR_COLUMN_NAME));
    entry.insert("elapsed_time_column_name".into(), json!(ELAPSED_TIME_COLUMN_NAME));
    entry.insert(
        "strategies".into(),
        Value::Array(
            strategies
                .iter()
                .map(|s| {
                    json!({
                        "language": LANGUAGE,
                        "engine": ENGINE,
                        "challenge": CHALLENGE,
                        "interface": INTERFACE,
                        "strategy_name": s.name,
                        "numerical_tolerance": s.numerical_tolerance,
                        "requires_gpu": s.requires_gpu,
                    })
                })
                .collect(),
        ),
    );
    entry.insert(
        "expected_regressor_values".into(),
        Value::Array(DATA_SIZES.iter().map(|s| json!(s.num_source_rows())).collect()),
    );

    fs::create_dir_all(path.parent().expect("registration path has a parent"))?;
    let mut buffer = Vec::new();
    let formatter = serde_json::ser::PrettyFormatter::with_indent(b"    ");
    serde::Serialize::serialize(
        &Value::Object(root),
        &mut serde_json::Serializer::with_formatter(&mut buffer, formatter),
    )?;
    buffer.push(b'\n');
    fs::write(&path, buffer)?;
    Ok(())
}

/// Appends to the run log; every open starts a new segment with a header line.
struct RunResultFileWriter {
    file: File,
}

impl RunResultFileWriter {
    // Columns sorted ordinally, as the Python and C# writers do; the leading space and the
    // trailing commas are what the summarizer expects.
    const COLUMNS: &'static str =
        "elapsed_time,engine,finished_at,interface,language,num_output_rows,num_source_rows,strategy_name,";

    fn open(path: &Path) -> Result<Self> {
        fs::create_dir_all(path.parent().expect("run log path has a parent"))?;
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        writeln!(file, " {}", Self::COLUMNS)?;
        Ok(RunResultFileWriter { file })
    }

    fn write(
        &mut self,
        strategy: &VanillaStrategy,
        size: &DataSize,
        elapsed: Duration,
        num_output_rows: usize,
    ) -> Result<()> {
        writeln!(
            self.file,
            "{},{ENGINE},{},{INTERFACE},{LANGUAGE},{num_output_rows},{},{},",
            elapsed.as_secs_f64(),
            chrono::Local::now().to_rfc3339(),
            size.num_source_rows(),
            strategy.name,
        )?;
        self.file.flush()?;
        Ok(())
    }
}

/// Same rule as the Python runners: max abs difference below tolerance scaled by rows per group.
fn verify_answer(
    strategy: &VanillaStrategy,
    size: &DataSize,
    expected: &[VanillaGroupResult],
    mut actual: Vec<VanillaGroupResult>,
) -> Result<()> {
    if actual.len() != expected.len() {
        bail!(
            "{} returned {} rows, expected {}",
            strategy.name,
            actual.len(),
            expected.len()
        );
    }
    actual.sort_by_key(|r| (r.grp, r.subgrp));
    let mut max_abs_diff = 0.0_f64;
    for (a, e) in actual.iter().zip(expected) {
        if (a.grp, a.subgrp) != (e.grp, e.subgrp) {
            bail!("{} has unexpected group ({}, {})", strategy.name, a.grp, a.subgrp);
        }
        for diff in [
            a.mean_of_c - e.mean_of_c,
            a.max_of_d - e.max_of_d,
            a.var_of_e - e.var_of_e,
            a.var_of_e2 - e.var_of_e2,
        ] {
            max_abs_diff = max_abs_diff.max(diff.abs());
        }
    }
    let allowed = strategy.numerical_tolerance * (size.points_per_index as f64 / 1e5).max(1.0);
    // an incomparable (NaN) difference fails too
    if max_abs_diff.partial_cmp(&allowed) != Some(std::cmp::Ordering::Less) {
        bail!(
            "{}: abs_diff={max_abs_diff} >= numerical_tolerance={allowed}",
            strategy.name
        );
    }
    Ok(())
}

pub fn main(args: Arguments) -> Result<()> {
    let strategies = registry();
    update_challenge_registration(&strategies)?;

    let strategy_names: Vec<String> = if args.strategies.is_empty() {
        strategies.iter().map(|s| s.name.to_string()).collect()
    } else {
        args.strategies.clone()
    };
    let size_codes: Vec<String> = if args.sizes.is_empty() {
        DATA_SIZES.iter().map(|s| s.code.to_string()).collect()
    } else {
        args.sizes.clone()
    };
    let by_name: HashMap<&str, &VanillaStrategy> = strategies.iter().map(|s| (s.name, s)).collect();
    let by_code: HashMap<&str, &DataSize> = DATA_SIZES.iter().map(|s| (s.code, s)).collect();
    for name in &strategy_names {
        if !by_name.contains_key(name.as_str()) {
            let choices: Vec<_> = strategies.iter().map(|s| s.name).collect();
            bail!("Unknown strategy {name}; choices are {}", choices.join(", "));
        }
    }
    for code in &size_codes {
        if !by_code.contains_key(code.as_str()) {
            let choices: Vec<_> = DATA_SIZES.iter().map(|s| s.code).collect();
            bail!("Unknown size {code}; choices are {}", choices.join(", "));
        }
    }

    let mut itinerary: Vec<(&str, &str)> = Vec::new();
    for name in &strategy_names {
        for code in &size_codes {
            for _ in 0..args.num_runs {
                itinerary.push((name, code));
            }
        }
    }
    if itinerary.is_empty() {
        info!("No runs to execute.");
        return Ok(());
    }
    if args.shuffle {
        let seed = args.random_seed.unwrap_or_else(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos() as u64)
        });
        itinerary.shuffle(&mut StdRng::seed_from_u64(seed));
    }

    let mut data_sets: HashMap<&str, (DataPoints, Vec<VanillaGroupResult>)> = HashMap::new();
    for code in &size_codes {
        if !data_sets.contains_key(code.as_str()) {
            info!("Loading data for {code}");
            let size = by_code[code.as_str()];
            data_sets.insert(code, (load_source_data(size)?, load_vanilla_answer(size)?));
        }
    }

    let mut writer = RunResultFileWriter::open(&result_file_path(&run_log_file_name())?)?;
    for (index, (name, code)) in itinerary.iter().enumerate() {
        info!("Working on {} of {}: {name} for {code}", index + 1, itinerary.len());
        let (strategy, size) = (by_name[name], by_code[code]);
        let (data, expected) = &data_sets[code];
        let started = Instant::now();
        let results = (strategy.calculate)(data, args.parallelism);
        let elapsed = started.elapsed();
        let num_output_rows = results.len();
        verify_answer(strategy, size, expected, results)?;
        writer.write(strategy, size, elapsed, num_output_rows)?;
    }
    Ok(())
}
