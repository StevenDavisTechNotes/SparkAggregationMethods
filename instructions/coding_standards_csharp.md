# Coding standards: C#

The C# code (`CSharp/CSharpDataFrame/`, .NET 9, `Nullable` and `ImplicitUsings` enabled, built with
`dotnet`) is described here by what it already does. There is no `.editorconfig` or formatter
config yet, so match the file you are editing. The other languages have their own files:
[Python](coding_standards_python.md), [Scala](coding_standards_scala.md),
[Rust](coding_standards_rust.md).

## Layout

- Mirror the Python tree: `Challenges/<Challenge>/` holds the runner, strategy directory and data types;
  `Challenges/<Challenge>/Strategies/` holds one strategy per file; `SharedBetweenChallenges/` holds the
  harness vocabulary (`CommonTypes.cs`, `RunnerBase.cs`, `ChallengeStrategyRegistry.cs`); `Utilities/`
  holds reusable numerics.
- File-scoped namespaces (`namespace CSharpDataFrame.Challenges.Vanilla;`); the namespace follows the
  directory. `using` directives go after the namespace line.
- One public type per file, and the file is named after the type.

## Formatting

- Four-space indent, braces on their own line (Allman) for types and methods; short single-statement `if`
  bodies in braces too.
- Line length 120.
- Multi-line calls and signatures put one argument per line, with named arguments when more than two are
  passed (`new VanillaGroupResult(Grp: ..., SubGrp: ...)`), and a trailing comma on multi-line initializers.
- Use `var` when the type is evident from the right-hand side.

## Naming and types

- `PascalCase` for types, methods, properties and constants; `camelCase` for locals and parameters;
  `_camelCase` for private fields.
- Immutable data is a `record` (`VanillaGroupResult`, `VanillaRunResult`). Strategies are `record` types
  deriving from the challenge's abstract method record (`VanillaChallengeMethod`).
- Strategy names come from `nameof(<Type>)`, never string literals: the type name **is** the published
  strategy name, and renaming it changes benchmark result identity. Types are named
  `<Challenge>CSharp<Variant>` (`VanillaCSharpSingleThreadWelford`).
- Strategies are registered in `<Challenge>StrategyDirectoryCSharp.Registry`, with `engine`,
  `solutionInterface`, `requiresGpu` and `numericalTolerance` set explicitly.
- Column names written to result files and registration JSON must match the Python ones (snake_case);
  enum values map to those strings through `[Description]` and `Describe()`.
- Statistics definitions match Python: population variance (divide by `n`), the same value in both
  variance columns.

## Logging and errors

- Inject `ILogger<T>` (`Microsoft.Extensions.Logging`) and log with message templates
  (`_logger.LogInformation("Loading data for {sizeCode}", code)`); never string interpolation in the
  template. No `Console.WriteLine` in library code.
- Throw specific exceptions with the strategy, path or value involved in the message
  (`InvalidOperationException($"{name}: abs_diff={x} >= ...")`).

## Performance-sensitive code

- Benchmarks run in `Release` (`dotnet run -c Release`); time only the strategy's `Calculate`.
- Do not allocate per row in a hot loop: use structs for accumulators, `CollectionsMarshal` for
  dictionary updates and index loops rather than LINQ, except in the strategy that is explicitly about LINQ.
- Parallel strategies take their degree of parallelism from `SixTestExecutionParameters`, and size
  partitions from the shared row budget, not a private constant.

## Tests and checks

- `dotnet build -c Release` must finish with 0 warnings and 0 errors.
- New tests, when added, go in a separate `*.Tests` project using xUnit, with methods named
  `<Behavior>_<Condition>`.
