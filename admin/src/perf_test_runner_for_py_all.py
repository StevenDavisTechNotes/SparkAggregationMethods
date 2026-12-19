#!python
# usage: uv run python -O -m src.perf_test_runner_for_py_all
#
# Advances the whole result set by one sample per (strategy, data size):
# 1. summarize results/<year>/*.csv and find the smallest and largest number_of_runs,
# 2. run every engine's runner with --target-num-samples <smallest + 1>, each one's full output going to a temporary
#    file in $env:TEMP. The engines are the four Python ones (py_ft, py_st, Dask, PySpark) plus Rust and C#.
#    Scala is excluded because it has no runner in this harness,
# 3. scan that output for errors. Known PySpark-on-Windows flakiness is tolerated; any other error, and any
#    non-zero exit that logged no recognizable error (cargo's "Error: ...", a .NET exception), is printed and
#    stops the run (exit code 1),
# 4. summarize again.
#
# With --planning-only every engine runs with --planning-only too: each prints the steps its top-up would run
# (<engine runner>: <strategy> <size code> lines, then <engine runner>: N planned steps), nothing is run or recorded,
# and the final summarize is skipped.
import logging
import os
import re
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

import pandas as pd  # type: ignore[unresolved-import]
from spark_agg_methods_common_python.perf_test_common import PLANNED_STEP_PREFIX, TESTING_ENVIRONMENT, TESTING_YEAR
from spark_agg_methods_common_python.utils.platform import setup_logging
from src.summarize_test_results import analyze_run_results

logger = logging.getLogger(__name__)

ADMIN_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = ADMIN_ROOT.parent
SUMMARY_FILE_PATTERN = f"../results/{TESTING_YEAR}/*_results.csv"
MAX_ERROR_BLOCK_LINES = 60


@dataclass(frozen=True)
class EngineRunner:
    name: str  # for log messages
    folder: str  # working directory under the repo root; results/ is written below it
    command: tuple[str, ...]  # starts the runner; "--target-num-samples N" is appended
    fallback_dirs: tuple[Path, ...] = ()  # where to look for command[0] when it is not on PATH
    is_pyspark: bool = False


def python_engine_runner(folder: str, module: str, *, is_pyspark: bool = False) -> EngineRunner:
    return EngineRunner(
        name=module,
        folder=folder,
        command=("uv", "run", "python", "-O", "-m", module),
        is_pyspark=is_pyspark,
    )


# cheapest first, so that a real problem surfaces before the hours of PySpark work
ENGINE_RUNNERS = (
    python_engine_runner("python_free_threaded", "src.perf_test_runner_for_py_ft"),
    python_engine_runner("python_single_threaded", "src.perf_test_runner_for_py_st"),
    EngineRunner(
        name="rust",
        folder="rust",
        command=("cargo", "run", "--release", "--"),
        fallback_dirs=(Path.home() / ".cargo" / "bin",),
    ),
    EngineRunner(
        name="CSharp",
        folder="CSharp",
        command=("dotnet", "run", "-c", "Release", "--project", "CSharpDataFrame", "--"),
        fallback_dirs=(Path.home() / ".dotnet", Path(os.environ.get("ProgramFiles", "")) / "dotnet"),
    ),
    python_engine_runner("python_dask", "src.perf_test_runner_for_dask"),
    python_engine_runner("py_spark", "src.perf_test_runner_for_pyspark", is_pyspark=True),
)

# A line that starts a log record, and so ends the continuation lines of the previous error.
LOG_RECORD_START = re.compile(r"^(?:(?:DEBUG|INFO|WARNING|ERROR|CRITICAL):|\d\d/\d\d/\d\d \d\d:\d\d:\d\d )")
# Lines that start something to report. Spark's own "ERROR Executor" / "ERROR TaskSetManager" records are task
# attempts that Spark retries; a step that finally fails is reported by tidy_session_pyspark.
ERROR_START = re.compile(
    r"^(?:Traceback \(most recent call last\):"
    r"|(?:ERROR|CRITICAL):"
    r"|\d\d/\d\d/\d\d \d\d:\d\d:\d\d ERROR tidy_session_pyspark:)"
)
CHILD_START = re.compile(r"^INFO:__main__:Child \d+/\d+ of ")
CHILD_FAILED = re.compile(r"^ERROR:__main__:Child failed:")
CHILDREN_SUMMARY = re.compile(r"^ERROR:__main__:\d+ child processes failed:")
# What PySpark on Windows does when its Python workers or sockets give out (see py_spark/README.md).
FLAKY_PYSPARK = re.compile(
    r"Python worker exited unexpectedly"
    r"|No buffer space available"
    r"|An established connection was aborted"
    r"|Connection reset"
    r"|Connection refused"
    r"|Py4JNetworkError"
    r"|Answer from Java side is empty"
    r"|java\.net\.SocketException"
    r"|Python worker failed to connect back"
)
# A Dask worker that is still heartbeating while the cluster closes logs this after the runner finished its work.
DASK_SHUTDOWN_NOISE = re.compile(r"CommClosedError: in <TCP \(closed\) ConnectionPool\.heartbeat_worker ")


@dataclass(frozen=True)
class FoundError:
    flaky: bool
    text: str


def find_errors(lines: list[str], is_pyspark: bool) -> list[FoundError]:
    """The errors in one engine runner's output, each marked as known PySpark flakiness or not.

    A "Child failed" record only says that a child process exited non-zero, so it takes the verdict of the errors
    its child logged: flaky if all were flaky, and not flaky if it logged none that explain the failure.
    """
    errors: list[FoundError] = []
    child_errors: list[FoundError] = []
    index = 0
    while index < len(lines):
        line = lines[index]
        index += 1
        if CHILD_START.match(line):
            child_errors = []
            continue
        if CHILDREN_SUMMARY.match(line):
            continue
        if CHILD_FAILED.match(line):
            if not child_errors:
                errors.append(FoundError(flaky=False, text=f"{line}\n(no error found in the child's output)"))
            continue
        if not ERROR_START.match(line):
            continue
        block = [line]
        while index < len(lines) and len(block) < MAX_ERROR_BLOCK_LINES and not LOG_RECORD_START.match(lines[index]):
            block.append(lines[index])
            index += 1
        text = "\n".join(block)
        flaky = (is_pyspark and FLAKY_PYSPARK.search(text) is not None) or DASK_SHUTDOWN_NOISE.search(text) is not None
        found = FoundError(flaky=flaky, text=text)
        errors.append(found)
        child_errors.append(found)
    return errors


def summarize_run_count_range() -> tuple[int, int]:
    """(smallest, largest) number_of_runs over every summarized (strategy, data size) of this environment.

    (0, 0) with no summary yet.
    """
    counts: list[int] = []
    for path in sorted(Path().glob(SUMMARY_FILE_PATTERN)):
        summary = pd.read_csv(path)
        number_of_runs_for_testing_environment = \
            summary.loc[summary["environment"] == TESTING_ENVIRONMENT, "number_of_runs"]
        counts.extend(int(x) for x in number_of_runs_for_testing_environment)
    return (min(counts), max(counts)) if counts else (0, 0)


def find_tool(name: str, fallback_dirs: tuple[Path, ...]) -> str:
    """Find an executable on PATH, or in the toolchain's default install folder.

    Same as _tool in scripts/run_native.py; admin is a separate uv project and cannot import scripts/.
    """
    found = shutil.which(name)
    if found is None:
        found = shutil.which(name, path=os.pathsep.join(str(d) for d in fallback_dirs))
    if found is None:
        raise FileNotFoundError(f"{name} not found; see README.md for installing the toolchain")
    return found


UNEXPLAINED_EXIT_TAIL_LINES = 20


def unexplained_exit(return_code: int, lines: list[str], errors: list[FoundError]) -> FoundError | None:
    """A non-zero exit that find_errors did not explain, as with cargo's ``Error: ...`` or a .NET exception, which
    have no Python-style error record. An exit explained only by known-flaky errors stays tolerated."""
    if return_code == 0 or errors:
        return None
    tail = "\n".join(lines[-UNEXPLAINED_EXIT_TAIL_LINES:])
    return FoundError(
        flaky=False,
        text=f"exited with {return_code} and logged no recognizable error; last lines:\n{tail}",
    )


def run_engine(runner: EngineRunner, target_num_samples: int, planning_only: bool) -> tuple[Path, int]:
    """Run one engine's runner, sending its output to a temporary file. Returns that file and the exit code."""
    output_dir = os.environ.get("TEMP", tempfile.gettempdir())
    with tempfile.NamedTemporaryFile(
            mode="w", prefix=f"{runner.folder}_", suffix=".log", dir=output_dir, delete=False,
    ) as output_file:
        output_path = Path(output_file.name)
        logger.debug(f"Running {runner.name} --target-num-samples {target_num_samples}; output in {output_path}")
        return_code = subprocess.run(
            [
                find_tool(runner.command[0], runner.fallback_dirs),
                *runner.command[1:],
                "--target-num-samples", str(target_num_samples),
                *(["--planning-only"] if planning_only else []),
            ],
            cwd=REPO_ROOT / runner.folder,
            stdout=output_file,
            stderr=subprocess.STDOUT,
            check=False,
        ).returncode
    if return_code != 0:
        logger.warning(f"{runner.name} exited with {return_code}")
    return output_path, return_code


def main(planning_only: bool) -> None:
    logger.debug(f"Running {__file__}")
    os.chdir(ADMIN_ROOT)  # summarize_test_results addresses ../results relative to admin
    analyze_run_results()
    smallest_num_runs, largest_num_runs = summarize_run_count_range()
    target_num_samples = smallest_num_runs + 1
    logger.debug(
        f"number_of_runs ranges from {smallest_num_runs} to {largest_num_runs}; "
        f"targeting {target_num_samples} samples")
    for runner in ENGINE_RUNNERS:
        output_path, return_code = run_engine(runner, target_num_samples, planning_only)
        lines = output_path.read_text(errors="replace").splitlines()
        errors = find_errors(lines=lines, is_pyspark=runner.is_pyspark)
        if (unexplained := unexplained_exit(return_code, lines, errors)) is not None:
            errors.append(unexplained)
        real_errors = [x for x in errors if not x.flaky]
        if real_errors:
            print(f"Error running {runner.name} (full output in {output_path}):")
            for error in real_errors:
                print(error.text)
            sys.exit(1)
        if errors:
            logger.warning(f"{runner.name}: ignored {len(errors)} known flakiness errors")
        if planning_only:
            planned = [x.removeprefix(PLANNED_STEP_PREFIX).strip() for x in lines if x.startswith(PLANNED_STEP_PREFIX)]
            for step in planned:
                print(f"{runner.name}: {step}")
            print(f"{runner.name}: {len(planned)} planned steps")
        output_path.unlink()  # kept only when a real error needs investigating
    if planning_only:
        return
    analyze_run_results()
    smallest_num_runs, largest_num_runs = summarize_run_count_range()
    logger.debug(f"number_of_runs now ranges from {smallest_num_runs} to {largest_num_runs}")
    logger.debug("Done!")


if __name__ == "__main__":
    setup_logging()
    if "--verbose" in sys.argv[1:]:
        logging.getLogger().setLevel(logging.DEBUG)
    try:
        main(planning_only="--planning-only" in sys.argv[1:])
    except KeyboardInterrupt:
        logger.warning("Interrupted!")
