import sys
import types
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
    QUICK_NUM_SIZES, ChallengeRunner, discover_challenge_runners, missing_runs, parse_request,
)


class FakeWriter:
    RUN_LOG_FILE_NAME = "fake_runs.csv"


def make_runner_module(name: str = "fake_vanilla_runner_x") -> types.ModuleType:
    module = types.ModuleType(name)
    module.CHALLENGE = Challenge.VANILLA  # ty: ignore[unresolved-attribute]
    module.DATA_SIZE_LIST_VANILLA_MAXIMAL = DATA_SIZE_LIST_VANILLA_MAXIMAL  # ty: ignore[unresolved-attribute]
    module.DATA_SIZE_LIST_VANILLA_MINIMAL = DATA_SIZE_LIST_VANILLA_MINIMAL  # ty: ignore[unresolved-attribute]
    FakeWriter.__module__ = name
    module.FakeWriter = FakeWriter  # ty: ignore[unresolved-attribute]
    return module


def make_registration(
        name: str, infeasible_beyond_regressor_value: int | None, infeasible_reason: str | None,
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
    module = make_runner_module()
    module.VANILLA_STRATEGY_REGISTRY_FAKE = [  # ty: ignore[unresolved-attribute]
        make_registration("a", 90000, "too big"),
        make_registration("b", None, None),
    ]
    cells = ChallengeRunner(module=module).declared_infeasible_cells()
    # 90000 rows is exactly 3_3_10k, so that size is infeasible and 3_3_1k is not
    assert cells == {("a", size_code) for size_code in ("3_3_10k", "3_3_100k", "3_3_1m", "3_3_10m")}


def test_missing_runs_and_itinerary_skip_declared_infeasible_cells():
    args = RunnerArgumentsBase(
        num_runs=2, random_seed=None, shuffle=False, sizes=["3_3_1k", "3_3_10k"], strategy_names=["a"],
        planning_only=False,
    )
    declared_infeasible = {("a", "3_3_10k")}
    assert missing_runs(
        args=args,
        timed_size_codes={"3_3_1k", "3_3_10k"},
        logged=Counter({("a", "3_3_1k"): 1}),
        declared_infeasible=declared_infeasible,
    ) == {("a", "3_3_1k"): 1}
    assert assemble_itinerary(args, declared_infeasible=declared_infeasible) == [("a", "3_3_1k")] * 2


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


def test_conventions_locate_size_list_writer_and_quick_sizes():
    runner = ChallengeRunner(module=make_runner_module())
    assert runner.size_list_name == "DATA_SIZE_LIST_VANILLA_MAXIMAL"
    assert runner.writer_class is FakeWriter
    assert runner.quick_size_codes == [x.size_code for x in DATA_SIZE_LIST_VANILLA_MINIMAL][:QUICK_NUM_SIZES]


def test_quick_request_restricts_sizes_and_disables_shuffle():
    runner = ChallengeRunner(module=make_runner_module())
    request = parse_request(["--quick"])
    argv = request.argv_for(runner)
    assert request.quick
    assert "--no-shuffle" in argv
    assert argv[argv.index("--size") + 1:] == runner.quick_size_codes
    assert parse_request(["--runs", "0"]).runner_argv == ["--runs", "0"]


def test_discovery_finds_runner_files_of_the_engine_suffix_only(tmp_path, monkeypatch):
    package_root = tmp_path / "fake_challenges_pkg"
    for challenge, suffix in (("alpha", "x"), ("beta", "x"), ("beta", "y"), ("gamma", "y")):
        folder = package_root / challenge
        folder.mkdir(parents=True, exist_ok=True)
        (folder / f"{challenge}_runner_{suffix}.py").write_text("")
    (package_root / "alpha" / "six_runner_base_x.py").write_text("")
    monkeypatch.syspath_prepend(str(tmp_path))
    import fake_challenges_pkg  # ty: ignore[unresolved-import]
    runners = discover_challenge_runners(fake_challenges_pkg, "x")
    assert [x.name for x in runners] == ["alpha_runner_x", "beta_runner_x"]
    sys.modules.pop("fake_challenges_pkg", None)
