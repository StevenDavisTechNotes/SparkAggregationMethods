# CLAUDE.md

Guidance for AI coding assistants working in this repository. Read this before
making changes; it captures the conventions that are not obvious from any single
file.

## What this repository is

A benchmark / reference implementation comparing **five data aggregation
challenges** implemented across **several compute engines** (PySpark, Dask,
single-threaded Python, free-threaded Python, Scala Spark, C# and Rust). It is companion code
for [Steven Davis's Tech Notes](https://stevendavistechnotes.blogspot.com/).
`README.md` has the challenge x engine status matrix and `METHODOLOGY.md` says what is timed and how far to trust it.

The interesting artifact is the *matrix*: challenge x engine x strategy. Most
work involves adding or maintaining a **strategy** — one concrete way of solving
one challenge on one engine — and keeping the surrounding registration and
result-logging plumbing consistent.

Challenges (`Challenge` enum in `perf_test_common.py`): `vanilla`, `bilevel`,
`conditional`, `sectional`, `dedupe`.

## Repository layout

Everything below lives under the repo root, which is also the `uv` project that
packages the shared `spark_agg_methods_common_python` package for the other sub-projects.

| Directory | Purpose | Python |
| --- | --- | --- |
| `.` | Root `uv` project; also packages `common_python/` | 3.14 |
| `admin/` | Whole-repo tooling (data generation, result summarization). Nothing imports it. | 3.14 |
| `common_python/` | Shared types, test harness, registry, domain logic. Package name `spark_agg_methods_common_python`. | 3.14 |
| `py_spark/` | PySpark implementations | 3.14 (Spark 4.2.1) |
| `python_dask/` | Dask implementations | 3.14 |
| `python_single_threaded/` | Pandas / plain Python baselines | 3.14 |
| `python_free_threaded/` | Threaded + queue-mediated implementations | 3.14t (GIL-free) |
| `simple_queued_pipelines/` | Git submodule: streaming pipeline components | 3.14t |
| `scala_spark/` | Scala Spark implementations (`sbt`) | JDK 17 |
| `CSharp/` | C# implementations (`dotnet`), vanilla only so far | .NET 9 |
| `rust/` | Rust implementations (`cargo`), vanilla only so far | stable toolchain |
| `scripts/` | Repo-wide lint/test runners invoked by pre-commit | root env |
| `results/<year>/` | Consolidated, summarized benchmark output, one row per environment, strategy and size | — |

Each Python sub-project is its **own `uv` project** with its own `pyproject.toml`,
`uv.lock`, and `.venv`; they cannot share one lockfile because the Python
versions differ that much. Sub-projects depend on the shared package via
`spark_agg_methods_common_python = { path = "..", editable = true }`.

`common_python/` is also its own `uv` project: its `pyproject.toml` is derived from
the root one (same name, dependencies and dev group, but `where = ["."]`; it deliberately
has no `[tool.isort]`, since isort finds the root one by walking up), and it has
its own `uv.lock` and `.venv`. The root project still packages `common_python/` (plus
`simple_queued_pipelines/`), which is what the other sub-projects' `path = ".."` source
installs, so a dependency change to the shared package must be made in **both**
`pyproject.toml` files.

## Environment

Primary development is on **Windows with PowerShell**, opened via
`python-workspace.code-workspace` (which deliberately omits `scala_spark`).
Prefer PowerShell syntax for scripts; `.ps1` helpers already exist in most
sub-projects.

```powershell
# From the repo root, once per sub-project you intend to run:
uv sync
cd common_python; uv sync; cd ..
cd admin; uv sync; cd ..
cd py_spark; uv sync; cd ..
cd python_dask; uv sync; cd ..
cd python_single_threaded; uv sync; cd ..
cd python_free_threaded; uv sync; cd ..
cd simple_queued_pipelines; uv sync; cd ..
```

If `simple_queued_pipelines/` is empty: `git submodule update --init --recursive`.

The non-Python projects need their own toolchains: JDK 17 and `sbt` for `scala_spark/`, the .NET 9 SDK for
`CSharp/`, and a stable Rust toolchain (`rustup`, plus a C compiler such as `build-essential` for the
`zstd` dependency of the Parquet reader) for `rust/`.

PySpark additionally needs JDK 17, a local Spark distribution, and Hadoop
`winutils` on Windows — see `py_spark/README.md` for the environment variables.

Test data location defaults to `%TEMP%\spark_test_data` and is overridable with
the `SPARK_PERF_TESTING_DATA_LOCATION` environment variable
(`perf_test_common.LOCAL_TEST_DATA_FILE_LOCATION`).

## Common commands

```powershell
# Generate the test data files (run once before benchmarking)
cd admin; uv run python -m src.generate_data_files

# Run every benchmark for one engine
cd python_dask; uv run python -O -m src.perf_test_runner_for_dask

# Smoke test: every challenge of one engine, smallest sizes, single pass, unshuffled
cd python_dask; uv run python -m src.perf_test_runner_for_dask --quick

# Advance every engine's results by one sample per cell: py_ft, py_st, Rust, C#, Dask, PySpark (not Scala).
# Runs each with --target-num-samples <smallest number_of_runs + 1>; the PySpark part takes hours
cd admin; uv run python -O -m src.perf_test_runner_for_py_all

# This is THE command for accumulating benchmark results. It is silent on success: it prints only negative
# information (an "Error running <engine>" report, a non-zero engine exit, a traceback, a flakiness warning),
# and exits 1 on a real error. Add --verbose to see progress. An engine's full output is kept in a temp
# file only when it failed. Never run another benchmark, smoke test or diagnostic while it runs: that
# taints the timings.

# C# and Rust spell the runner flags --num-runs, --sizes, --strategies, and both accept --target-num-samples
# (top up to N timings per cell; exclusive with --num-runs) and --planning-only

# Preview what the main accumulation would run, without running or recording anything: every engine prints one
# "<engine runner>: <strategy> <size code>" line per step its top-up would run, then "<engine runner>: N planned steps".
# Takes seconds; declared-infeasible cells never appear.
cd admin; uv run python -O -m src.perf_test_runner_for_py_all --planning-only
# Every engine runner also takes --planning-only on its own (with --runs, --target-num-samples or --quick): it prints
# one "Planned step: <strategy> <size code>" line per step and runs and records nothing.

# Refresh the strategy registry without benchmarking (one engine, then all of them)
cd python_dask; uv run python -m src.perf_test_runner_for_dask --runs 0
uv run python scripts/run_all.py --register

# Run one challenge, small sizes, single pass
uv run python -m src.challenges.vanilla.vanilla_runner_dask --runs 1 --no-shuffle --size 3_3_1 3_3_10

# Summarize accumulated results (all environments) into results/<year>/*.csv
cd admin; uv run python -m src.summarize_test_results

# Repo-wide checks (what pre-commit runs)
uv run python scripts/run_all.py --pytest
uv run python scripts/run_all.py --flake8
uv run python scripts/run_all.py --autopep8
uv run python scripts/run_all.py --ty
uv run python scripts/run_all.py --quick-run
# C# and Rust: dotnet format / cargo fmt, then dotnet build -warnaserror / cargo clippy -D warnings, then cargo test
uv run python scripts/run_native.py [--format] [--check] [--test] [--exclude CSharp|rust]
# pyright is opt-in (not run by pre-commit, not in the default set); uses the global npm install
# (`npm install -g pyright`) with each project's own .venv
uv run python scripts/run_all.py --pyright
# No tool flag = autopep8, flake8, ty and pytest; --exclude <project> (repeatable) skips a sub-project

# Scala
cd scala_spark; sbt compile; sbt test

# C# (run from CSharp/, which is where results/ is written; needs the .NET 9 SDK)
cd CSharp; dotnet build -c Release; dotnet run -c Release --project CSharpDataFrame -- --num-runs 1

# Rust (run from rust/, which is where results/ is written)
cd rust; cargo build --release; cargo test --release; cargo run --release -- --num-runs 1
```

Runners take a consistent CLI: `--runs`, `--size`, `--strategy`,
`--shuffle/--no-shuffle`, `--random-seed`, plus engine-specific flags
(`--have-gpu` on Dask, `--cloud-mode` on the PySpark dedupe runner).

Run benchmarks with `-O` so assertions do not distort timings.

**Running the main accumulation unattended** (an AI session): start it as a plain background job with no
deadline and no output filter, then block on it once; do not poll and do not use a supervised service with
`notify`, which wakes the session on every match.

```bash
cd admin && uv run python -O -m src.perf_test_runner_for_py_all; echo "exit code $?"
```

Because a clean run prints nothing, the job's result is empty apart from `exit code 0`; any other output
is a problem to fix. Foreground calls are capped at 3600 s, so it must be a background job (bash tool:
`timeout: 0`). Afterwards, check that every registered non-Scala strategy gained timings, then repeat.

## Architecture

### The harness

`common_python/spark_agg_methods_common_python/perf_test_common.py` holds the
shared vocabulary: the `Challenge`, `CalcEngine`, `SolutionLanguage`, and
`SolutionInterface*` enums, `ChallengeMethodRegistrationBase`,
`DataSetDescriptionBase`, `RunnerArgumentsBase`, `RunResultBase`, and
`assemble_itinerary`. Engine-specific subclasses live in each sub-project under
`src/challenges/six_field_test_data/`.

### Anatomy of a challenge directory

```txt
<engine>/src/challenges/<challenge>/
    <challenge>_runner_<engine>.py             # CLI entry point + result logging
    <challenge>_strategy_directory_<engine>.py # the strategy registry list
    <challenge>_test_data_types_<engine>.py    # engine-specific dataset types
    domain_logic/                              # shared, engine-specific helpers
    strategies/using_<engine>/                 # one file per strategy
```

Engine suffixes used throughout file and function names: `_pyspark`, `_dask`,
`_py_st` (single threaded), `_py_ft` (free threaded).

### Runner responsibilities

Every `*_runner_*.py` follows the same shape — copy an existing one rather than
inventing a new structure:

1. Module-level `LANGUAGE` / `ENGINE` / `CHALLENGE` constants.
2. `parse_args()` returning a frozen `Arguments(RunnerArgumentsBase)` dataclass,
   with `--size` and `--strategy` choices derived from the data-size list and the
   strategy registry.
3. `prepare_data_sets()`.
4. A `*RunResultFileWriter` subclass declaring `RUN_LOG_FILE_NAME`
   (`results/<year>/<environment>/<challenge>_<engine>_runs.csv`).
5. `do_test_runs()` — walks `assemble_itinerary(args)`, executes one strategy per
   step, verifies the answer within the strategy's numerical tolerance, writes a
   run result, and skips writing for `debugging_only` data sizes.
6. `update_challenge_registration()` — writes this engine's strategy metadata to
   `results/<year>/challenge_strategy_registration.json`.
7. `main()` = parse args, update registration, run, log "Done!".

### The strategy registry

`challenge_strategy_registry.py` defines the Pydantic schema for
`results/<year>/challenge_strategy_registration.json`, one per engine directory. Each registration's `result_file_path` maps an environment (`windows`, `wsl`) to that environment's run log, so the file is shared by all environments and each one adds its own entry.
`CHALLENGE_STRATEGY_REGISTRATION_MAP` maps each `CalcEngine` to its **relative**
path — keep these relative; hardcoded absolute paths were a known past defect.
`admin/src/summarize_test_results.py` reads the consolidated registry plus each
engine's run logs, for every environment in each registration's `result_file_path`, to produce `results/<year>/<challenge>_results.csv` with an `environment` column.

Registration is regenerated by running any runner with `--runs 0`, so the JSON is
generated output — change the strategy directory, not the JSON.

The one exception is `scala_spark/results/2026/challenge_strategy_registration.json`: Scala has no Python
runner, so that file is hand-written and describes the (2018-era) Scala `vanilla` strategies as data only.
The C# and Rust runners are not Python, but they write their own registration JSON
(`CSharp/results/<year>/` and `rust/results/<year>/`) in the same schema, plus run logs in the same CSV format;
`ENGINE_FOLDER_MAP` points the Python summarizer at those folders, so it reads all engines alike.
Running either with `--num-runs 0` refreshes its registration without benchmarking.

Each strategy registration also declares, with no defaults so that none can be forgotten, the data sizes it cannot
run: `infeasible_beyond_regressor_value` (every size whose regressor value, the `regressor_column_name`, is at or above
it is infeasible; `None` when every size is feasible) and `infeasible_reason` (set exactly when the value is). Runners
never schedule a declared-infeasible cell, the top-up planning never counts it as short, and
`admin/src/summarize_test_results.py` leaves it out of the results. A strategy that nevertheless returns
`("infeasible", reason)` for a size it did not declare is a bug: the runner raises and the run stops. The strategy's own
size check stays as the backstop that makes the declaration trustworthy. The C# and Rust registrations and Scala's
hand-written one carry `null` for both.

## Conventions

Detailed per-language style (layout, naming, typing, paths, logging, CLI patterns) is in
[`instructions/coding_standards_python.md`](instructions/coding_standards_python.md),
[`instructions/coding_standards_scala.md`](instructions/coding_standards_scala.md),
[`instructions/coding_standards_csharp.md`](instructions/coding_standards_csharp.md) and
[`instructions/coding_standards_rust.md`](instructions/coding_standards_rust.md); read the one for the
language you are changing before writing new code. The rules below are the ones the tooling enforces or that are easy to get wrong.

- **Line length 120** (`setup.cfg` for flake8/pycodestyle, `[tool.isort]` in the
  root `pyproject.toml`), max complexity 10.
- **isort** with `multi_line_output = 5` and trailing commas. Import order matters
  to pre-commit; let the tool sort rather than hand-editing. The only config is the root
  `[tool.isort]` (plus the submodule's own copy); isort finds it by walking up from each file, so
  do not pass `--settings-file pyproject.toml` in a sub-project's `.vscode/settings.json`: that
  resolves to the sub-project's section-less `pyproject.toml` and silently falls back to isort defaults.
- **Formatting** is `autopep8`, not black.
- **Type checking** is `ty` at commit time; `pyrightconfig.json` files exist for
  the IDE.
- **Tests** are co-located with the code they test and named `*_test.py`
  (each `pytest.ini` sets `python_files = *_test.py`). There is no separate
  `tests/` tree.
- **Logging, never `print()`** in library or strategy code. Use
  `logger = logging.getLogger(__name__)` and call `setup_logging()` from
  `utils/platform.py` in `__main__` blocks.
- **Frozen dataclasses** for arguments, dataset descriptions, and registrations.
- **Strategy names** come from `name_of_function(...)` rather than string
  literals, so the function name *is* the published strategy name. Renaming a
  strategy function changes benchmark result identity.
- `strategy_name_2018` links a strategy to its name in the original 2018 blog
  posts; it is `None` when there is no counterpart.
  `strategy_name_2023` does the same for the 2023 results under `results/2023/`, which keep their original
  names unmodified, so 2018, 2023 and 2026 results can be compared.
- **Hardware-dependent tuning**: `TARGET_ROWS_PER_PARTITION` in `perf_test_common.py` is the one row budget (per
  Dask partition or chunk, per single-threaded batch). Derive any row-based sizing from it rather than adding a
  per-strategy constant, so result differences reflect architecture, not tuning. Re-tune it when the benchmark
  hardware changes. PySpark deliberately keeps its own smaller `MAX_DATA_POINTS_PER_SPARK_PARTITION`.
- **Shared test data, IO is part of the test**: every engine, C# and Rust included, must read the same Parquet
  files (and answer files) that `admin/src/generate_data_files.py` writes under
  `SPARK_PERF_TESTING_DATA_LOCATION`. Never generate or compute test data inside a runner or strategy, and never
  substitute a private copy or format. How efficiently an engine reads those files is part of what the benchmark
  measures, so the Parquet read is inside the timer in every runner. Keep the C# and Rust harness as close to the
  Python one as possible (same shuffle default, no pause between steps; only PySpark has mitigations for its own
  problems). See `METHODOLOGY.md`.
- **Spell checking**: `cspell.json` files exist at the root and per sub-project.
  Add genuinely new domain words rather than working around a warning.

## Adding a new strategy

1. Add the implementation under
   `<engine>/src/challenges/<challenge>/strategies/using_<engine>/`, named
   `<challenge>_<engine>_<interface>_<variant>.py`, exporting one function of the
   same name.
2. Append a registration entry in `<challenge>_strategy_directory_<engine>.py`,
   setting `interface`, `numerical_tolerance`, `requires_gpu`, `infeasible_beyond_regressor_value` and
   `infeasible_reason`. The two infeasible fields are the smallest regressor value in
   `DATA_SIZE_LIST_<CHALLENGE>_MAXIMAL` at which the strategy's own size check returns `"infeasible"` and its reason,
   or both `None`; the C# and Rust registration writers emit `null` for both.
3. Run the runner with `--runs 0` to regenerate
   `results/<year>/challenge_strategy_registration.json`, and commit that change.
4. Smoke-test on the smallest sizes before running the full benchmark.

## Pre-commit

Hooks are configured in `.pre-commit-config.yaml` and are `fail_fast`. Install
them in both repositories:

```powershell
uv run pre-commit install
cd simple_queued_pipelines; uv run pre-commit install; cd ..
```

On commit: isort, autopep8, flake8, `ty`, the fast test suite (`py_spark`
excluded), and `scripts/run_native.py` (`dotnet format`/`cargo fmt`, `dotnet build -warnaserror`/`cargo clippy`, `cargo test`). On push: the full test suite.

## In-flight work and known rough edges

This repo is mid-way through a cleanup pass; `instructions/Sprucing2026.md` is the live
checklist. When touching these areas, expect breakage rather than assuming the
current state is intentional:

- Only `common_python`, `py_spark`, and `simple_queued_pipelines` currently
  contain `*_test.py` files. The other projects are in the sweep but collect
  nothing, which `scripts/run_all.py --pytest` tolerates by accepting pytest exit
  code 5. New strategies mostly arrive untested.
- Some runners are deliberately not implemented, and have no file and no placeholder: Dask dedupe and
  sectional, single-threaded dedupe, and free-threaded bilevel, conditional, sectional and dedupe.
  Finishing them is tracked work (`instructions/Sprucing2026.md` item 6), not incidental cleanup.
- Azure Data Lake support exists behind an `in_cloud_mode` flag
  (`--cloud-mode` on the PySpark dedupe runner, `IsCloudMode` in Scala). It was
  only briefly exercised and is not part of routine testing.

Prefer finishing or removing confusing unfinished work over expanding it. Leave
clearly-scoped unfinished work in place unless it makes the code look
unprofessional to an external reader.
