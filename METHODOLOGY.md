# Methodology

## Read this first

The timings in this repository are **indicative, not a controlled benchmark**. There are few samples per cell, one
machine produced all of them, and the harnesses are not identical across languages. Use the results to rank
strategies *within one engine* and to judge orders of magnitude. Do not use them to rank languages or engines
against each other.

## What one sample is

One sample is one row of a run log under `<engine>/results/<year>/<environment>/`: the wall-clock time of one
strategy at one data size, in one run. The row also records the finish time and the numbers of source and output rows.

## What is timed

| Engine | Clock | The timer starts | The timer stops | Parquet read inside the timer |
|---|---|---|---|---|
| Python single-threaded, free-threaded | `time.time()` (wall clock), `six_runner_base_py_*.py` | just before the strategy's `delegate(...)` is called | when the strategy returns its result frame | yes |
| Dask | `time.time()`, `six_runner_base_dask.py` | just before `delegate(...)`; the `LocalCluster` is started before the timer | after `.compute()` brings the answer to the driver (or when the strategy returns a pandas frame) | yes |
| PySpark | `time.time()`, `six_runner_base_pyspark.py` | just before `delegate(...)`; the Spark session exists already | after `.toPandas()` or `.collect()` brings the answer to the driver | yes |
| C# | `Stopwatch` (`VanillaRunnerCSharpDF.RunOneStep`) | just before `SixTestDataLoader.LoadSourceData` | when `method.Calculate` returns | yes: the Parquet file is read into a `DataPoint[]` on every step |
| Rust | `Instant` (`rust/src/vanilla/runner.rs`) | just before `load_source_data` | when `(strategy.calculate)` returns | yes: the Parquet file is read into column vectors on every step |

Every engine reads the same Parquet files inside the timer, so IO efficiency is part of the test. Every Python
strategy opens the file itself (`pq.read_table` or `pd.read_parquet` for the single-threaded and free-threaded ones,
`open_source_data_as_ddf` or `_bag` for Dask, `open_source_data_as_df` or `_rdd` for PySpark). The C# and Rust runners
read it once per step, before calling the strategy, and drop the data after the timer stops. The C# and Rust numbers
before 2026-12-14 excluded the read; those logs were deleted and re-run, so none remain in the results.

## What is excluded

For every engine:

- verifying the answer, which happens after the timer stops,
- generating the data (`admin/src/generate_data_files.py`),
- writing the result row,
- starting the Spark session or the Dask cluster,
- the pause between steps: only the PySpark runners call `gc.collect()` and sleep 0.1 s, a mitigation for PySpark's
  own problems so that they are not counted against its timings. No other engine, C# and Rust included, pauses.

Strategies declare the data sizes they cannot run (`infeasible_beyond_regressor_value` in the strategy registration:
every size whose regressor value is at or above it). The runners never schedule those cells, the summary omits them,
and a strategy that returns "infeasible" for any other size stops the run, so an infeasible size never gets a row.

## Harness differences

| | Single-threaded | Free-threaded | Dask | PySpark | C# | Rust |
|---|---|---|---|---|---|---|
| Parallelism | 1 | threads and queues, by design of each strategy | `LocalCluster` of 5 worker processes with 1 thread each for the strategies that need a cluster; Dask's default scheduler for the others | `local[5,...]`, `spark.default.parallelism` 10, driver 2g, executor 3g | `DefaultParallelism` 10 (twice `LOCAL_NUM_EXECUTORS`) | `available_parallelism`, 8 here |
| Row budget | `TARGET_ROWS_PER_PARTITION` = 2^20 | same | same | `MAX_DATA_POINTS_PER_SPARK_PARTITION` = 5 x 10^3, kept on purpose | none | none |
| Run order | shuffled | shuffled | shuffled | shuffled | shuffled | shuffled |

**There is no warm-up anywhere.** .NET's tiered JIT and Numba's `@njit` compilation can land inside a timed sample.
Every engine shuffles by default. The order is set by `--shuffle` / `--no-shuffle` (C# takes `--shuffle false`,
Rust only `--no-shuffle`); the committed results used the defaults.

## Hardware and software

All 2026 results, for both environments (`windows` and `wsl`, told apart by the `environment` column), come from one
machine:

- CPU: Intel Core Ultra 7 258V, 8 cores, 8 threads
- RAM: 32 GiB installed
- OS: Windows 11 Pro 64-bit, and WSL2 Ubuntu 24.04.5 (kernel 6.6.87.2-microsoft-standard-WSL2) on the same host.
  WSL sees 15.7 GiB of RAM and 4 GiB of swap, WSL2's default limits.

Versions: Python 3.14 (3.14t for free-threaded), PySpark 4.2.1, Dask 2026.8.0 (`python_dask/uv.lock`), JDK 17,
.NET SDK 9.0.321, rustc 1.100.1. The Scala project builds against Spark 3.5.9 (`scala_spark/build.sbt`) and was last
run in 2018. The results under `results/2023/` came from different hardware and software; they are kept apart from
the 2026 ones and are not comparable with them.

## Number of rounds

`number_of_runs` differs between strategies, sizes, engines and environments: some cells have one timing, one
(Dask, WSL) has 14. `admin/src/perf_test_runner_for_py_all.py` raises every cell to the smallest count plus one by
running each engine with `--target-num-samples`. As of 2026-12-14, per engine and environment, across the 2026 summaries:

| Engine | Environment | Fewest runs | Median | Most runs |
|---|---|---|---|---|
| Dask | windows | 1 | 1 | 2 |
| Dask | wsl | 2 | 2 | 14 |
| PySpark | windows | 1 | 3 | 13 |
| PySpark | wsl | 1 | 2 | 8 |
| Python free-threaded | windows | 2 | 2 | 3 |
| Python free-threaded | wsl | 2 | 2 | 2 |
| Python single-threaded | windows | 1 | 2 | 5 |
| Python single-threaded | wsl | 2 | 2 | 2 |
| C# (DataFrame) | wsl | 3 | 3 | 3 |
| C# (native) | wsl | 3 | 3 | 3 |
| Rust | wsl | 3 | 3 | 3 |

The table is a snapshot; regenerate it with:

```powershell
cd admin
uv run python -c "import pandas as pd,glob; d=pd.concat(pd.read_csv(f) for f in glob.glob('../results/2026/*_results.csv')); print(d.groupby(['engine','environment']).number_of_runs.agg(['min','median','max']).to_string())"
```

## How the summary columns are computed

`admin/src/summarize_test_results.py` (`analyze_elapsed_time_samples`) reports, per challenge, strategy, engine,
environment and size:

- `elapsed_time_avg`: the mean of the samples,
- `elapsed_time_std`: the sample standard deviation (ddof = 1), when there is more than one sample,
- `elapsed_time_rl` and `elapsed_time_rh`: `avg` -/+ 1.96 x (`std` / 0.95), which is about 2.06 sample standard
  deviations.

`rl` and `rh` are a spread of single timings. They are **not** a confidence interval of the mean (there is no division
by the square root of the sample count). With two or three samples, treat them as a rough range only.

## Committed result files

51 CSV files are tracked. Sixteen are the 2023 legacy results (different hardware, see above). The other 35 are
2026: 30 raw run logs (`<engine>/results/2026/<environment>/*_runs*.csv`) and 5 consolidated summaries
(`results/2026/<challenge>_results.csv`). Seven of the 30 raw logs are zero-byte files: a runner opened the log but no
step completed, so those cells have no 2026 data. Re-count with:

```sh
git ls-files '*results/2026*' | grep 'csv$' | xargs wc -c | sort -n | head
```

## Known threats to validity

- One machine; no replication.
- WSL2 is a virtual machine, so the `wsl` rows are not native Linux timings.
- No CPU pinning, no frequency control, no control of background load.
- The OS page cache is warm after the first read of a file, so the Parquet read charged to Python strategies is mostly
  the cost of decoding cached bytes, not of disk access.
- Very few samples per cell, and no outlier handling.
- No warm-up: JIT and compilation costs can appear in a timed sample.
- Scala has no 2026 numbers.

## Reproducing

[README.md](README.md) covers generating the data and running each engine. To advance every engine except Scala by
one sample, run `uv run python -O -m src.perf_test_runner_for_py_all` from `admin/`; the PySpark part takes hours.
