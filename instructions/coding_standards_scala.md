# Coding standards: Scala

<!-- cSpell: ignore scalafmt, println -->

Tooling-enforced rules for the repo are in `CLAUDE.md`; the Python rules are in
[coding_standards_python.md](coding_standards_python.md).

The Scala code (`scala_spark/`, Scala 2.12.18, Spark 3.5.9, `sbt`) is older and less
uniform than the Python. There is no `scalafmt` config. Follow the dominant style below
and match the file you are editing.

## Layout

- Sources live directly under `scala_spark/src/` (`Compile / scalaSource` is overridden):
  `challenges/<challenge>/` and `common/`. Package declaration mirrors the directory
  (`package challenges.vanilla`, `package common`).
- One `object` per strategy (`VanillaRDDReduce`, `MethodRDDGroupBy`) exposing a `run(...)`
  with the shared delegate signature; `Runner.scala` holds the registry and `main`.
- Imports: `java.*`, then `scala.*`, then third-party (`org.apache...`), then project
  packages (`common.FileHelper`), separated by blank lines. Group braces are spelled
  `{SparkConf, SparkContext}`; both `{ RDD }` and `{RDD}` appear, prefer no padding.

## Formatting

- Two-space indent. Continuation lines for parameter lists are indented four spaces:

  ```scala
  def run(
      dataSize: Long,
      listData: IndexedSeq[DataPoint],
      sc: SparkContext,
      spark: SparkSession): (RDD[AggResult], DataFrame, Dataset[AggResult]) = {
  ```

- Case-class fields: one per line; column-align the types when the class is a wide record
  (`FirstName:     String`), otherwise a single space after the colon.
- Spark pipelines: one call per line, leading dot, two- or four-space extra indent.
- Remove trailing whitespace on lines you touch (the existing files carry a lot of it).
- Braces on the same line as the `def`/`if`/`else`; `if (cond)` with a space.

## Naming and types

- `PascalCase` for objects, classes and case classes; `camelCase` for `val`/`def`.
- Case classes are `final case class`. Result and domain records are immutable; mutable
  `var` is limited to small helpers (`FileHelper.openAppend`).
- Column and field names that must match the Python/CSV schemas keep their original casing
  (`running_sum_of_C`, `mean_of_C`, `FirstName`); do not camel-case them.
- Prefer explicit return types on public `def`s. Wrap shared tuples in a named case class
  (`ComputationMethod`, `ItineraryStop`, `RunResult`) rather than passing bare tuples.
- Prefer `Option` over `null` in new code. Existing strategies return `(rdd, null, null)`
  for the unused slots of the delegate tuple; keep that convention only where the delegate
  signature requires it.

## Logging and errors

- Log through a `Serializable` holder with a `@transient lazy val log =
  Logger.getLogger(getClass.getName)` (`LogHolder`) so it can be used inside closures. Do
  not use `println` in library code.
- Fail loudly with an exception carrying the path or name involved
  (`throw new Exception(s"Unable to delete ${file.getAbsolutePath}")`).
- Use string interpolation (`s"..."`) rather than concatenation.

## Spark specifics

- Strategy names mirror the Python ones where a counterpart exists; keep the same
  statistics definitions (sample variance with `count - 1`, `NaN` for undefined results).
- Spark and shapeless dependencies are declared in `build.sbt`; Spark is `% "provided"`.
- Cloud (Azure Data Lake) behavior stays behind the `IsCloudMode` flag.
