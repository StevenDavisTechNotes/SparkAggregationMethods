#!python
# usage: .\.venv\Scripts\activate.ps1 ; python -O -m src.challenges.conditional.conditional_runner_dask
import argparse
import gc
import logging
import time
from dataclasses import dataclass

import pandas as pd
from spark_agg_methods_common_python.challenge_strategy_registry import (
    ChallengeResultLogFileRegistration, ChallengeStrategyRegistration,
    update_challenge_strategy_registration_single_repo,
)
from spark_agg_methods_common_python.challenges.conditional.conditional_record_runs import (
    ConditionalPythonRunResultFileWriter, ConditionalRunResult,
)
from spark_agg_methods_common_python.challenges.conditional.conditional_test_data_types import (
    DATA_SIZE_LIST_CONDITIONAL_MAXIMAL, DATA_SIZE_LIST_CONDITIONAL_MINIMAL, ConditionalDataSetDescription,
)
from spark_agg_methods_common_python.challenges.six_field_test_data.six_test_data_types import (
    SixTestExecutionParameters, fetch_six_data_set_answer,
)
from spark_agg_methods_common_python.perf_test_common import (
    ELAPSED_TIME_COLUMN_NAME, LOCAL_NUM_EXECUTORS, TESTING_ENVIRONMENT, CalcEngine, Challenge, RunnerArgumentsBase,
    RunResultBase, SolutionLanguage, assemble_itinerary, construct_result_file_path, declared_infeasible_cells,
    print_planned_itinerary, raise_undeclared_infeasible,
)
from spark_agg_methods_common_python.perf_test_runner_common import ChallengeRunner
from spark_agg_methods_common_python.utils.platform import setup_logging
from src.challenges.conditional.conditional_strategy_directory_dask import CONDITIONAL_STRATEGY_REGISTRY_DASK
from src.challenges.six_field_test_data.dask_cluster import shutdown_dask_client
from src.challenges.six_field_test_data.six_runner_base_dask import six_run_one_step_in_dask_itinerary
from src.challenges.six_field_test_data.six_test_data_for_dask import SixTestDataSetDask, six_prepare_data_set_dask

LANGUAGE = SolutionLanguage.PYTHON
ENGINE = CalcEngine.DASK
CHALLENGE = Challenge.CONDITIONAL

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ConditionalDataSetWAnswerDask(SixTestDataSetDask):
    answer: pd.DataFrame


@dataclass(frozen=True)
class Arguments(RunnerArgumentsBase):
    have_gpu: bool
    exec_params: SixTestExecutionParameters


def parse_args() -> Arguments:
    sizes_max = [x.size_code for x in DATA_SIZE_LIST_CONDITIONAL_MAXIMAL]
    sizes_min = [x.size_code for x in DATA_SIZE_LIST_CONDITIONAL_MINIMAL]
    strategy_names = sorted(x.strategy_name for x in CONDITIONAL_STRATEGY_REGISTRY_DASK)

    parser = argparse.ArgumentParser()
    parser.add_argument("--random-seed", type=int)
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--size-minimal", default=False, action=argparse.BooleanOptionalAction)
    parser.add_argument("--size", choices=sizes_max, nargs="+")
    parser.add_argument("--shuffle", default=True, action=argparse.BooleanOptionalAction)
    parser.add_argument("--planning-only", default=False, action="store_true")
    parser.add_argument("--have-gpu", default=True, action=argparse.BooleanOptionalAction)
    parser.add_argument("--strategy", choices=strategy_names, default=strategy_names, nargs="*")
    args = parser.parse_args()

    if args.size is not None:
        sizes = args.size
    elif args.size_minimal:
        sizes = sizes_min
    else:
        sizes = sizes_max
    return Arguments(
        have_gpu=args.have_gpu,
        num_runs=args.runs,
        random_seed=args.random_seed,
        shuffle=args.shuffle,
        sizes=sizes,
        strategy_names=args.strategy,
        planning_only=args.planning_only,
        exec_params=SixTestExecutionParameters(
            default_parallelism=2 * LOCAL_NUM_EXECUTORS,
            num_executors=LOCAL_NUM_EXECUTORS,
        ),
    )


def prepare_data_sets(
        args: Arguments,
) -> list[ConditionalDataSetWAnswerDask]:
    data_sets = [
        ConditionalDataSetWAnswerDask(
            data_description=size,
            data=six_prepare_data_set_dask(
                exec_params=args.exec_params,
                data_description=size,
            ),
            answer=fetch_six_data_set_answer(CHALLENGE, size),
        )
        for size in DATA_SIZE_LIST_CONDITIONAL_MAXIMAL
        if size.size_code in args.sizes
    ]
    return data_sets


class ConditionalDaskRunResultFileWriter(ConditionalPythonRunResultFileWriter):
    RUN_LOG_FILE_NAME: str = "conditional_dask_runs.csv"

    def __init__(self):
        super().__init__(
            engine=ENGINE,
            log_file_name=__class__.RUN_LOG_FILE_NAME,
        )


def do_test_runs(
        args: Arguments,
        itinerary: list[tuple[str, str]],
) -> None:
    if len(itinerary) == 0:
        logger.info("No runs to execute.")
        return
    keyed_implementation_list = {
        x.strategy_name: x for x in CONDITIONAL_STRATEGY_REGISTRY_DASK}
    keyed_data_sets = {x.data_description.size_code: x for x in prepare_data_sets(args)}
    with ConditionalDaskRunResultFileWriter() as file:
        for index, (strategy_name, size_code) in enumerate(itinerary, start=1):
            challenge_method_registration = keyed_implementation_list[strategy_name]
            data_set = keyed_data_sets[size_code]
            logger.info("Working on %d of %d" % (index, len(itinerary)))
            logger.info(f"Working on {challenge_method_registration.strategy_name} "
                        f"for {data_set.data_description.size_code}")
            try:
                match six_run_one_step_in_dask_itinerary(
                    challenge=CHALLENGE,
                    exec_params=args.exec_params,
                    challenge_method_registration=challenge_method_registration,
                    data_set=data_set,
                    correct_answer=data_set.answer,
                ):
                    case RunResultBase() as base_run_result:
                        if not data_set.data_description.debugging_only:
                            file.write_run_result(
                                challenge_method_registration=challenge_method_registration,
                                run_result=ConditionalRunResult(
                                    num_source_rows=base_run_result.num_source_rows,
                                    elapsed_time=base_run_result.elapsed_time,
                                    num_output_rows=base_run_result.num_output_rows,
                                    finished_at=base_run_result.finished_at,
                                ),
                            )
                    case ("infeasible", reason):
                        raise_undeclared_infeasible(
                            challenge_method_registration=challenge_method_registration,
                            data_description=data_set.data_description,
                            reason=reason,
                        )
                    case other:
                        raise ValueError(
                            "{strategy_name} unexpected returned a {other_type}"
                            .format(
                                strategy_name=challenge_method_registration.strategy_name,
                                other_type=type(other)
                            )
                        )
            except KeyboardInterrupt as ex:
                raise ex
            except Exception as ex:
                logger.error(
                    "Error in {strategy_name} for {size_code}: {ex}"
                    .format(
                        strategy_name=challenge_method_registration.strategy_name,
                        size_code=data_set.data_description.size_code,
                        ex=ex,
                    )
                )
                raise ex
            gc.collect()
            time.sleep(0.1)


def update_challenge_registration():
    result_file_path = construct_result_file_path(ConditionalDaskRunResultFileWriter.RUN_LOG_FILE_NAME)
    update_challenge_strategy_registration_single_repo(
        language=LANGUAGE,
        engine=ENGINE,
        challenge=CHALLENGE,
        registration=ChallengeResultLogFileRegistration(
            result_file_path={TESTING_ENVIRONMENT: result_file_path.as_posix()},
            regressor_column_name=ConditionalDataSetDescription.regressor_field_name(),
            elapsed_time_column_name=ELAPSED_TIME_COLUMN_NAME,
            expected_regressor_values=[
                x.regressor_value
                for x in DATA_SIZE_LIST_CONDITIONAL_MAXIMAL
                if not x.debugging_only
            ],
            strategies=[
                ChallengeStrategyRegistration(
                    language=LANGUAGE,
                    engine=ENGINE,
                    challenge=CHALLENGE,
                    interface=x.interface,
                    strategy_name=x.strategy_name,
                    numerical_tolerance=x.numerical_tolerance.value,
                    requires_gpu=x.requires_gpu,
                    infeasible_beyond_regressor_value=x.infeasible_beyond_regressor_value,
                    infeasible_reason=x.infeasible_reason,
                )
                for x in CONDITIONAL_STRATEGY_REGISTRY_DASK
            ]
        ),
    )


def main() -> None:
    logger.info(f"Running {__file__}")
    args = parse_args()
    update_challenge_registration()
    itinerary = assemble_itinerary(
        args,
        declared_infeasible=declared_infeasible_cells(
            strategy_registry=CONDITIONAL_STRATEGY_REGISTRY_DASK,
            data_sizes=DATA_SIZE_LIST_CONDITIONAL_MAXIMAL,
        ),
    )
    if args.planning_only:
        print_planned_itinerary(itinerary)
        return
    try:
        do_test_runs(args, itinerary)
    finally:
        shutdown_dask_client()
    logger.info("Done!")


CHALLENGE_RUNNER = ChallengeRunner(
    module_name=__name__,
    challenge=CHALLENGE,
    strategy_registry=CONDITIONAL_STRATEGY_REGISTRY_DASK,
    data_sizes_maximal=DATA_SIZE_LIST_CONDITIONAL_MAXIMAL,
    data_sizes_minimal=DATA_SIZE_LIST_CONDITIONAL_MINIMAL,
    run_log_file_name=ConditionalDaskRunResultFileWriter.RUN_LOG_FILE_NAME,
    parse_args=parse_args,
    main=main,
)


if __name__ == "__main__":
    setup_logging()
    try:
        main()
    except KeyboardInterrupt:
        logger.warning("Interrupted!")
