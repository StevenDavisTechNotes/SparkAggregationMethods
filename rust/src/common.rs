//! Shared vocabulary: data location, result paths, data loading and the vanilla result row.

use std::fs::File;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use arrow_array::{Array, Float64Array, Int32Array};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

pub const TESTING_YEAR: u32 = 2026;
pub const ELAPSED_TIME_COLUMN_NAME: &str = "elapsed_time";
/// Prefix of each line `--planning-only` prints; perf_test_runner_for_py_all collects them (same literal as
/// `PLANNED_STEP_PREFIX` in perf_test_common.py).
pub const PLANNED_STEP_PREFIX: &str = "Planned step:";
pub const REGRESSOR_COLUMN_NAME: &str = "num_source_rows";
pub const NUM_GROUPS: usize = 9;
/// The one row budget per partition, shared with the Python projects (`TARGET_ROWS_PER_PARTITION`).
pub const TARGET_ROWS_PER_PARTITION: usize = 1 << 20;

/// Columns vanilla uses, in the order they appear in the source file schema.
const COLUMN_NAMES: [&str; 5] = ["grp", "subgrp", "C", "D", "E"];

/// The folder holding the six-field files, under the shared test data location.
pub fn data_location() -> PathBuf {
    let root = match std::env::var_os("SPARK_PERF_TESTING_DATA_LOCATION") {
        Some(path) => PathBuf::from(path),
        None => std::env::temp_dir().join("spark_test_data"),
    };
    root.join("SixField_Test_Data")
}

/// Keeps results from different environments apart: "windows" or "wsl".
pub fn testing_environment() -> Result<&'static str> {
    if cfg!(windows) {
        return Ok("windows");
    }
    let release = std::fs::read_to_string("/proc/sys/kernel/osrelease").unwrap_or_default();
    if release.to_lowercase().contains("microsoft") {
        return Ok("wsl");
    }
    bail!("Unsupported environment: only windows and wsl are recognized")
}

/// `results/<year>/<environment>/<file_name>`, relative to the working directory.
pub fn result_file_path(file_name: &str) -> Result<PathBuf> {
    Ok(Path::new("results")
        .join(TESTING_YEAR.to_string())
        .join(testing_environment()?)
        .join(file_name))
}

/// One vanilla data size: `3_3_<scale>` with `NUM_GROUPS` groups of `scale` rows each.
#[derive(Clone, Debug)]
pub struct DataSize {
    pub code: &'static str,
    pub points_per_index: usize,
}

impl DataSize {
    pub fn num_source_rows(&self) -> usize {
        NUM_GROUPS * self.points_per_index
    }
}

pub const DATA_SIZES: [DataSize; 8] = [
    DataSize {
        code: "3_3_1",
        points_per_index: 1,
    },
    DataSize {
        code: "3_3_10",
        points_per_index: 10,
    },
    DataSize {
        code: "3_3_100",
        points_per_index: 100,
    },
    DataSize {
        code: "3_3_1k",
        points_per_index: 1_000,
    },
    DataSize {
        code: "3_3_10k",
        points_per_index: 10_000,
    },
    DataSize {
        code: "3_3_100k",
        points_per_index: 100_000,
    },
    DataSize {
        code: "3_3_1m",
        points_per_index: 1_000_000,
    },
    DataSize {
        code: "3_3_10m",
        points_per_index: 10_000_000,
    },
];

/// The source columns vanilla needs, one vector per column.
pub struct DataPoints {
    pub grp: Vec<i32>,
    pub subgrp: Vec<i32>,
    pub c: Vec<f64>,
    pub d: Vec<f64>,
    pub e: Vec<f64>,
}

impl DataPoints {
    pub fn len(&self) -> usize {
        self.grp.len()
    }
}

/// One output row; variances are population variances.
#[derive(Clone, Debug, PartialEq)]
pub struct VanillaGroupResult {
    pub grp: i32,
    pub subgrp: i32,
    pub mean_of_c: f64,
    pub max_of_d: f64,
    pub var_of_e: f64,
    pub var_of_e2: f64,
}

pub fn load_source_data(size: &DataSize) -> Result<DataPoints> {
    let path = data_location().join(format!(
        "six_field_source_data_3_3_{}_modern.parquet",
        size.points_per_index
    ));
    let file = File::open(&path).with_context(|| format!("opening {}", path.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let indices: Vec<usize> = COLUMN_NAMES
        .iter()
        .map(|name| builder.schema().index_of(name))
        .collect::<std::result::Result<_, _>>()?;
    let mask = ProjectionMask::roots(builder.parquet_schema(), indices);
    let reader = builder.with_projection(mask).with_batch_size(1 << 16).build()?;

    let rows = size.num_source_rows();
    let mut data = DataPoints {
        grp: Vec::with_capacity(rows),
        subgrp: Vec::with_capacity(rows),
        c: Vec::with_capacity(rows),
        d: Vec::with_capacity(rows),
        e: Vec::with_capacity(rows),
    };
    for batch in reader {
        let batch = batch?;
        let ints = |name: &str| -> Result<&Int32Array> {
            batch
                .column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<Int32Array>())
                .with_context(|| format!("column {name} is not int32"))
        };
        let floats = |name: &str| -> Result<&Float64Array> {
            batch
                .column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
                .with_context(|| format!("column {name} is not float64"))
        };
        for (column, name) in [(&mut data.grp, "grp"), (&mut data.subgrp, "subgrp")] {
            let array = ints(name)?;
            anyhow::ensure!(array.null_count() == 0, "column {name} has nulls");
            column.extend_from_slice(array.values());
        }
        for (column, name) in [(&mut data.c, "C"), (&mut data.d, "D"), (&mut data.e, "E")] {
            let array = floats(name)?;
            anyhow::ensure!(array.null_count() == 0, "column {name} has nulls");
            column.extend_from_slice(array.values());
        }
    }
    anyhow::ensure!(
        data.len() == rows,
        "{} has {} rows, expected {}",
        path.display(),
        data.len(),
        rows
    );
    Ok(data)
}

/// Reads the expected vanilla answer, ordered by (grp, subgrp).
pub fn load_vanilla_answer(size: &DataSize) -> Result<Vec<VanillaGroupResult>> {
    let path = data_location().join(format!("vanilla_answer_data_3_3_{}.csv", size.points_per_index));
    let mut reader = csv::Reader::from_path(&path).with_context(|| format!("opening {}", path.display()))?;
    let headers = reader.headers()?.clone();
    let column = |name: &str| {
        headers
            .iter()
            .position(|h| h == name)
            .with_context(|| format!("{} has no column {name}", path.display()))
    };
    let (grp, subgrp) = (column("grp")?, column("subgrp")?);
    let (mean_c, max_d) = (column("mean_of_C")?, column("max_of_D")?);
    let (var_e, var_e2) = (column("var_of_E")?, column("var_of_E2")?);
    let mut rows = Vec::new();
    for record in reader.records() {
        let record = record?;
        rows.push(VanillaGroupResult {
            grp: record[grp].parse()?,
            subgrp: record[subgrp].parse()?,
            mean_of_c: record[mean_c].parse()?,
            max_of_d: record[max_d].parse()?,
            var_of_e: record[var_e].parse()?,
            var_of_e2: record[var_e2].parse()?,
        });
    }
    rows.sort_by_key(|r| (r.grp, r.subgrp));
    Ok(rows)
}
