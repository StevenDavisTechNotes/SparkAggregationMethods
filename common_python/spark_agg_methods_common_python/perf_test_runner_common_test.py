from collections import Counter

import pytest
from spark_agg_methods_common_python.challenges.vanilla.vanilla_test_data_types import (
    DATA_SIZE_LIST_VANILLA_MAXIMAL, DATA_SIZE_LIST_VANILLA_MINIMAL,
)
from spark_agg_methods_common_python.perf_test_common import (
    CalcEngine, Challenge, ChallengeMethodRegistrationBase, RunnerArgumentsBase, SolutionInterfaceInvalid,
    SolutionLanguage, assemble_itinerary,
)
from spark_agg_methods_common_python.perf_test_runner_common import (
    QUICK_NUM_SIZES, ChallengeRunner, missing_runs, parse_request, shortfall_groups,
)


def unused_parse_args() -> RunnerArgumentsBase:
    raise AssertionError("not called")


def unused_main() -> None:
    raise AssertionError("not called")


def make_challenge_runner(
    registry: list[ChallengeMethodRegistrationBase] | None = None,
) -> ChallengeRunner:
    return ChallengeRunner(
        module_name="fake.vanilla_runner_x",
        challenge=Challenge.VANILLA,
        strategy_registry=registry or [],
        data_sizes_maximal=DATA_SIZE_LIST_VANILLA_MAXIMAL,
        data_sizes_minimal=DATA_SIZE_LIST_VANILLA_MINIMAL,
        run_log_file_name="fake_runs.csv",
        parse_args=unused_parse_args,
        main=unused_main,
    )


def make_registration(
    name: str,
    infeasible_beyond_regressor_value: int | None,
    infeasible_reason: str | None,
) -> ChallengeMethodRegistrationBase:
    return ChallengeMethodRegistrationBase(
        strategy_name_2018=None,
        strategy_name_2023=None,
        strategy_name=name,
        language=SolutionLanguage.PYTHON,
        engine=CalcEngine.SINGLE_THREADED,
        interface=SolutionInterfaceInvalid.INVALID,
        requires_gpu=False,
        infeasible_beyond_regressor_value=infeasible_beyond_regressor_value,
        infeasible_reason=infeasible_reason,
        delegate=lambda: None,
    )


def test_declared_infeasible_cells_start_at_the_threshold():
    cells = make_challenge_runner(
        [
            make_registration("a", 90000, "too big"),
            make_registration("b", None, None),
        ]
    ).declared_infeasible_cells()
    # 90000 rows is exactly 3_3_10k, so that size is infeasible and 3_3_1k is not
    assert cells == {
        ("a", size_code) for size_code in ("3_3_10k", "3_3_100k", "3_3_1m", "3_3_10m")
    }


def test_missing_runs_and_itinerary_skip_declared_infeasible_cells():
    args = RunnerArgumentsBase(
        num_runs=2,
        random_seed=None,
        shuffle=False,
        sizes=["3_3_1k", "3_3_10k"],
        strategy_names=["a"],
        planning_only=False,
    )
    declared_infeasible = {("a", "3_3_10k")}
    assert missing_runs(
        args=args,
        timed_size_codes={"3_3_1k", "3_3_10k"},
        logged=Counter({("a", "3_3_1k"): 1}),
        declared_infeasible=declared_infeasible,
    ) == {("a", "3_3_1k"): 1}
    assert (
        assemble_itinerary(args, declared_infeasible=declared_infeasible)
        == [("a", "3_3_1k")] * 2
    )


def test_shortfall_groups_cover_exactly_the_missing_cells():
    args = RunnerArgumentsBase(
        num_runs=3,
        random_seed=None,
        shuffle=False,
        sizes=["s1", "s2", "s3"],
        strategy_names=["a", "b"],
        planning_only=False,
    )
    remaining = {("a", "s1"): 2, ("a", "s2"): 1, ("b", "s2"): 2, ("b", "s3"): 2}
    groups = shortfall_groups(args, remaining)
    covered = Counter(
        (strategy, size)
        for shortfall, strategies, sizes in groups
        for strategy in strategies
        for size in sizes
        for _ in range(shortfall)
    )
    assert covered == Counter({cell: n for cell, n in remaining.items() for _ in range(n)})


def test_infeasible_fields_must_be_set_together():
    with pytest.raises(ValueError):
        make_registration("a", 90000, None)
    with pytest.raises(ValueError):
        make_registration("a", None, "too big")


def test_planning_only_is_passed_to_the_challenge_runners():
    request = parse_request(["--target-num-samples", "3", "--planning-only"])
    assert request.planning_only
    assert request.runner_argv == ["--planning-only", "--runs", "3"]
    assert not parse_request(["--runs", "1"]).planning_only


def test_name_run_log_and_quick_sizes():
    runner = make_challenge_runner()
    assert runner.runner_name == "vanilla_runner_x"
    assert runner.run_log_file_name == "fake_runs.csv"
    assert (
        runner.quick_size_codes
        == [x.size_code for x in DATA_SIZE_LIST_VANILLA_MINIMAL][:QUICK_NUM_SIZES]
    )


def test_quick_request_restricts_sizes_and_disables_shuffle():
    runner = make_challenge_runner()
    request = parse_request(["--quick"])
    argv = request.argv_for(runner)
    assert request.quick
    assert "--no-shuffle" in argv
    assert argv[argv.index("--size") + 1:] == runner.quick_size_codes
    assert parse_request(["--runs", "0"]).runner_argv == ["--runs", "0"]
