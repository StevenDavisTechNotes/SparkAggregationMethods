"""Shared machinery of the per-engine ``perf_test_runner_for_*`` scripts.

Each script accepts ``--quick`` (a smoke test of each challenge's smallest sizes) and either ``--runs N`` (every
strategy and size exactly N more times; ``--runs 0`` only refreshes the strategy registrations) or
``--target-num-samples N`` (only what is missing so that every feasible strategy and size has at least N timings in
the challenge's run log, so an interrupted run can be repeated). Cells a strategy declares infeasible
(``infeasible_beyond_regressor_value``) are never scheduled or counted as short. ``--planning-only`` prints the
steps that would run, one ``Planned step: <strategy> <size code>`` line each, and runs and records nothing.
"""

import argparse
import logging
import sys
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass

from spark_agg_methods_common_python.perf_test_common import (
    Challenge, ChallengeMethodRegistrationBase, DataSetDescriptionBase, RunnerArgumentsBase, construct_result_file_path,
    declared_infeasible_cells,
)

logger = logging.getLogger(__name__)

QUICK_NUM_SIZES = 2

type Cell = tuple[str, str]  # (strategy name, size code)


@dataclass(frozen=True)
class ChallengeRunner:
    """One challenge's runner for one engine, bound to its module by constructor arguments rather than reflection."""

    module_name: (
        str  # the runner module's full dotted ``__name__``; what ``python -m`` runs
    )
    challenge: Challenge
    strategy_registry: Sequence[ChallengeMethodRegistrationBase]
    data_sizes_maximal: Sequence[
        DataSetDescriptionBase
    ]  # what the runner logs: its DATA_SIZE_LIST_<CHALLENGE>_MAXIMAL
    data_sizes_minimal: Sequence[
        DataSetDescriptionBase
    ]  # its DATA_SIZE_LIST_<CHALLENGE>_MINIMAL
    run_log_file_name: str  # the run log writer's RUN_LOG_FILE_NAME
    parse_args: Callable[[], RunnerArgumentsBase]
    main: Callable[[], None]

    @property
    def runner_name(self) -> str:
        return self.module_name.rsplit(".", 1)[-1]

    def declared_infeasible_cells(self) -> set[Cell]:
        return declared_infeasible_cells(
            strategy_registry=self.strategy_registry,
            data_sizes=self.data_sizes_maximal,
        )

    @property
    def quick_size_codes(self) -> list[str]:
        """The smallest sizes, for a quick smoke test: the first of the challenge's ``_MINIMAL`` list."""
        return [x.size_code for x in self.data_sizes_minimal][:QUICK_NUM_SIZES]

    def timed_size_codes(self) -> set[str]:
        """The data sizes whose runs are logged; debugging-only sizes are run but never recorded."""
        return {x.size_code for x in self.data_sizes_maximal if not x.debugging_only}

    def count_logged_runs(self) -> Counter[Cell]:
        """How many timings each (strategy, size code) already has in this challenge's run log."""
        sizes = [x for x in self.data_sizes_maximal if not x.debugging_only]
        regressor_column = sizes[0].regressor_field_name()
        size_code_by_regressor = {str(x.regressor_value): x.size_code for x in sizes}
        log_path = construct_result_file_path(self.run_log_file_name)
        counts: Counter[Cell] = Counter()
        if not log_path.exists():
            return counts
        columns: list[str] = []
        for line in log_path.read_text().splitlines():
            if line.startswith(" "):  # a header; result lines never start with a blank
                columns = line.strip().split(",")
            elif columns and "," in line and not line.startswith("#"):
                row = dict(zip(columns, line.split(",")))
                size_code = size_code_by_regressor.get(row.get(regressor_column, ""))
                if size_code is not None:
                    counts[(row["strategy_name"], size_code)] += 1
        return counts


def missing_runs(
    args: RunnerArgumentsBase,
    timed_size_codes: set[str],
    logged: Counter[Cell],
    declared_infeasible: set[Cell],
) -> dict[Cell, int]:
    shortfalls = {
        (strategy_name, size_code): args.num_runs - logged[(strategy_name, size_code)]
        for strategy_name in args.strategy_names
        for size_code in args.sizes
        if size_code in timed_size_codes
        and (strategy_name, size_code) not in declared_infeasible
    }
    return {cell: n for cell, n in shortfalls.items() if n > 0}


def shortfall_groups(
    args: RunnerArgumentsBase,
    remaining: dict[Cell, int],
) -> list[tuple[int, list[str], list[str]]]:
    """(shortfall, strategy names, size codes) groups whose cross products cover exactly the cells of ``remaining``.

    A runner runs every listed strategy at every listed size, so a group's strategies must all lack the same
    number of runs at the same sizes; otherwise cells that are already complete would be run again.
    """
    sizes_by_strategy_and_shortfall: dict[tuple[str, int], list[str]] = {}
    for size_code in args.sizes:
        for strategy_name in args.strategy_names:
            shortfall = remaining.get((strategy_name, size_code))
            if shortfall is not None:
                sizes_by_strategy_and_shortfall.setdefault((strategy_name, shortfall), []).append(size_code)
    strategies_by_group: dict[tuple[int, tuple[str, ...]], list[str]] = {}
    for (strategy_name, shortfall), size_codes in sizes_by_strategy_and_shortfall.items():
        strategies_by_group.setdefault((shortfall, tuple(size_codes)), []).append(strategy_name)
    return [
        (shortfall, strategy_names, list(size_codes))
        for (shortfall, size_codes), strategy_names in sorted(
            strategies_by_group.items(), key=lambda item: (-item[0][0], item[0][1]))
    ]


@dataclass(frozen=True)
class PerfRunnerRequest:
    num_runs: int  # the exact number of runs per cell, or with ``top_up`` the number of timings to end up with
    top_up: bool
    runner_argv: list[str]  # what the challenge runners' own parse_args should see
    planning_only: bool  # print the steps that would run; run and record nothing
    quick: bool = (
        False  # a smoke test: one run of each challenge's smallest sizes, unshuffled
    )

    def argv_for(self, challenge: ChallengeRunner) -> list[str]:
        """The command line arguments for one challenge's runner."""
        return [
            *self.runner_argv,
            *(["--size", *challenge.quick_size_codes] if self.quick else []),
        ]


def parse_request(argv: list[str]) -> PerfRunnerRequest:
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument(
        "--runs",
        type=int,
        help="run every strategy and size exactly this many times (default 1)",
    )
    parser.add_argument(
        "--target-num-samples",
        type=int,
        help="run only what is missing so that every feasible strategy and size has at least this many logged timings",
    )
    parser.add_argument(
        "--quick",
        action="store_true",
        help="smoke test: one run (unless --runs says otherwise) of each challenge's smallest sizes, unshuffled",
    )
    parser.add_argument(
        "--planning-only",
        action="store_true",
        help="print the (strategy, size) steps that would run; run and record nothing",
    )
    args, runner_argv = parser.parse_known_args(argv)
    if args.runs is not None and args.target_num_samples is not None:
        parser.error("--runs and --target-num-samples cannot be specified together")
    top_up = args.target_num_samples is not None
    num_runs = (
        args.target_num_samples
        if args.target_num_samples is not None
        else args.runs
        if args.runs is not None
        else 1
    )
    if num_runs < 0:
        parser.error("the number of runs or samples cannot be negative")
    return PerfRunnerRequest(
        num_runs=num_runs,
        top_up=top_up,
        runner_argv=[
            *(["--no-shuffle"] if args.quick else []),
            *runner_argv,
            *(["--planning-only"] if args.planning_only else []),
            "--runs",
            str(num_runs),
        ],
        planning_only=args.planning_only,
        quick=args.quick,
    )


def run_challenges_in_process(
    *,
    request: PerfRunnerRequest,
    challenges: list[ChallengeRunner],
) -> None:
    """Run each challenge's ``main()`` in this process, once per distinct shortfall when topping up."""
    program = sys.argv[0]
    for challenge in challenges:
        sys.argv = [program, *request.argv_for(challenge)]
        if not request.top_up:
            challenge.main()
            continue
        args = challenge.parse_args()
        timed_size_codes = challenge.timed_size_codes()
        declared_infeasible = challenge.declared_infeasible_cells()
        remaining = missing_runs(
            args=args,
            timed_size_codes=timed_size_codes,
            logged=challenge.count_logged_runs(),
            declared_infeasible=declared_infeasible,
        )
        for shortfall, strategy_names, size_codes in shortfall_groups(args, remaining):
            sys.argv = [
                program,
                *request.argv_for(challenge),
                "--runs",
                str(shortfall),
                "--size",
                *size_codes,
                "--strategy",
                *strategy_names,
            ]
            challenge.main()
        sys.argv = [program, *request.argv_for(challenge)]
        if request.planning_only:
            continue  # nothing was recorded
        short = missing_runs(
            args=args,
            timed_size_codes=timed_size_codes,
            logged=challenge.count_logged_runs(),
            declared_infeasible=declared_infeasible,
        )
        if remaining:
            logger.info(
                f"{challenge.runner_name}: {len(short)} cells still below {args.num_runs} timings: {sorted(short)}"
            )
