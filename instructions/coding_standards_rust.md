# Coding standards: Rust

The Rust code (`rust/`, crate `spark_agg_methods_rust`, edition 2024, stable toolchain, built with `cargo`)
follows the standard Rust style. The other languages have their own files:
[Python](coding_standards_python.md), [Scala](coding_standards_scala.md),
[C#](coding_standards_csharp.md).

## Layout

- Mirror the Python tree: `src/vanilla/` holds one challenge (`mod.rs` registry, `runner.rs`,
  `accumulators.rs`), `src/vanilla/strategies/` holds **one strategy per file with one exported function
  of the same name as the file**, and `src/common.rs` holds shared vocabulary and data loading.
- Run `cargo` from `rust/`: `results/<year>/<environment>/` is written relative to the working directory.
- Commit `Cargo.lock`; `target/` is ignored.

## Formatting and lints

- `cargo fmt` formatting, with `max_width = 120` once a `rustfmt.toml` is added; until then do not reformat
  files wholesale.
- `cargo build --release` must finish with no warnings, and `cargo clippy` should be clean when installed.
- Four-space indent, trailing commas in multi-line literals and calls (`rustfmt` does this).

## Naming and types

- `snake_case` for functions, modules and variables; `PascalCase` for types; `SCREAMING_SNAKE_CASE` for
  constants.
- Strategy functions are named `<challenge>_rust_<variant>` (`vanilla_rust_welford`). The registry builds
  names with `stringify!(<function>)`, never string literals, so the function name **is** the published
  strategy name and renaming it changes benchmark result identity.
- Strategy signature: `fn(&DataPoints, usize) -> Vec<VanillaGroupResult>`; the `usize` is the thread budget.
- Data is columnar (`Vec<i32>`, `Vec<f64>` per column); load only the columns a challenge uses.
- Names written to result files and registration JSON match the Python ones (`rust`, `rust_native`,
  `num_source_rows`, `elapsed_time`, ...).
- Statistics definitions match Python: population variance (divide by `n`), the same value in both
  variance columns. The tolerance is a named constant shared by the strategies.

## Errors and logging

- Return `anyhow::Result` from anything that touches files, parsing or arguments; add context with
  `.with_context(|| format!(...))` naming the path or value. Reserve `panic!`/`assert!` for broken
  invariants inside a strategy.
- Log with `log::info!` (initialized by `env_logger` in `main`); no `println!` in library code.

## Performance-sensitive code

- Benchmarks run with `cargo run --release`; the release profile uses `lto = "fat"` and
  `codegen-units = 1`. Time only the strategy call.
- Avoid per-row allocation and cloning in hot loops; reserve capacity up front.
- Parallel strategies use a local `rayon::ThreadPoolBuilder` sized from the passed thread budget and
  partition by `TARGET_ROWS_PER_PARTITION`, the same row budget as the Python projects.

## Tests

- Unit tests live in a `#[cfg(test)] mod tests` beside the code, and run with `cargo test --release`.
  Cover every registered strategy against hand-computed values.
