#!python
# usage: uv run python -O -m src.challenges.sectional.sectional_runner_py_st
# cSpell: ignore wasb, sparkperftesting, Reqs
import argparse
import datetime as dt
import gc
import logging
import time
from dataclasses import dataclass
from typing import Literal

import pandas as pd
from spark_agg_methods_common_python.challenge_strategy_registry import (
    ChallengeResultLogFileRegistration, ChallengeStrategyRegistration,
    update_challenge_strategy_registration_single_repo,
)
from spark_agg_methods_common_python.challenges.sectional.sectional_persist_test_data import AnswerFileSectional
from spark_agg_methods_common_python.challenges.sectional.sectional_record_runs import (
    SectionalPythonRunResultFileWriter, SectionalRunResult,
)
from spark_agg_methods_common_python.challenges.sectional.sectional_test_data_types import (
    DATA_SIZE_LIST_SECTIONAL_MAXIMAL, DATA_SIZE_LIST_SECTIONAL_MINIMAL, SECTION_SIZE_MAXIMUM,
    SectionalDataSetDescription, StudentSummary, sectional_derive_source_test_data_file_path,
    sectional_verify_correctness,
)
from spark_agg_methods_common_python.perf_test_common import (
    ELAPSED_TIME_COLUMN_NAME, LOCAL_NUM_EXECUTORS, TESTING_ENVIRONMENT, CalcEngine, Challenge,
    NumericalToleranceExpectations, RunnerArgumentsBase, RunResultBase, SolutionLanguage, assemble_itinerary,
    construct_result_file_path, declared_infeasible_cells, print_planned_itinerary, raise_undeclared_infeasible,
)
from spark_agg_methods_common_python.perf_test_runner_common import ChallengeRunner
from spark_agg_methods_common_python.utils.pandas_helpers import make_pd_dataframe_from_list_of_named_tuples
from spark_agg_methods_common_python.utils.platform import setup_logging
from src.challenges.sectional.sectional_strategy_directory_py_st import (
    SECTIONAL_STRATEGY_REGISTRY_PYTHON_SINGLE_THREADED,
)
from src.challenges.sectional.sectional_test_data_types_py_st import (
    SectionalChallengeMethodPythonSingleThreadedRegistration, SectionalDataSetPyST, SectionalExecutionParametersPyOnly,
)

logger = logging.getLogger(__name__)

LANGUAGE = SolutionLanguage.PYTHON
ENGINE = CalcEngine.SINGLE_THREADED
CHALLENGE = Challenge.SECTIONAL


@dataclass(frozen=True)
class Arguments(RunnerArgumentsBase):
    check_answers: bool
    exec_params: SectionalExecutionParametersPyOnly


def parse_args() -> Arguments:
    sizes_max = [x.size_code for x in DATA_SIZE_LIST_SECTIONAL_MAXIMAL]
    sizes_min = [x.size_code for x in DATA_SIZE_LIST_SECTIONAL_MINIMAL]
    strategy_names = sorted(x.strategy_name for x in SECTIONAL_STRATEGY_REGISTRY_PYTHON_SINGLE_THREADED)

    parser = argparse.ArgumentParser()
    parser.add_argument("--check", default=True, action=argparse.BooleanOptionalAction,
                        help="When debugging skipping this will speed up the startup")
    parser.add_argument("--random-seed", type=int)
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--size-minimal", default=False, action=argparse.BooleanOptionalAction)
    parser.add_argument("--size", choices=sizes_max, nargs="+")
    parser.add_argument("--shuffle", default=True, action=argparse.BooleanOptionalAction)
    parser.add_argument("--planning-only", default=False, action="store_true")
    parser.add_argument("--strategy", choices=strategy_names, default=strategy_names, nargs="*")
    args = parser.parse_args()

    if args.size is not None:
        sizes = args.size
    elif args.size_minimal:
        sizes = sizes_min
    else:
        sizes = sizes_max
    return Arguments(
        check_answers=args.check,
        num_runs=args.runs,
        random_seed=args.random_seed,
        shuffle=args.shuffle,
        sizes=sizes,
        strategy_names=args.strategy,
        planning_only=args.planning_only,
        exec_params=SectionalExecutionParametersPyOnly(
            # for ExecutionParametersBase
            default_parallelism=2 * LOCAL_NUM_EXECUTORS,
            num_executors=LOCAL_NUM_EXECUTORS,
        ),
    )


def prepare_data_sets(
        args: Arguments,
) -> list[SectionalDataSetPyST]:
    datasets: list[SectionalDataSetPyST] = []
    for data_description in DATA_SIZE_LIST_SECTIONAL_MAXIMAL:
        if data_description.size_code not in args.sizes:
            continue
        file_path = sectional_derive_source_test_data_file_path(data_description)
        if not file_path.exists():
            raise FileNotFoundError(f"Missing file {file_path}")
        correct_answer = AnswerFileSectional.read_answer_file_sectional(data_description)
        datasets.append(
            SectionalDataSetPyST(
                data_description=data_description,
                correct_answer=correct_answer,
                section_maximum=SECTION_SIZE_MAXIMUM,
            ))
    return datasets


class SectionalPythonSTRunResultFileWriter(SectionalPythonRunResultFileWriter):
    RUN_LOG_FILE_NAME: str = "sectional_python_single_threaded_runs.csv"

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
        x.strategy_name: x for x in SECTIONAL_STRATEGY_REGISTRY_PYTHON_SINGLE_THREADED}
    keyed_data_sets = {x.data_description.size_code: x for x in prepare_data_sets(args)}
    with SectionalPythonSTRunResultFileWriter() as file:
        for index, (strategy_name, size_code) in enumerate(itinerary, start=1):
            challenge_method_registration = keyed_implementation_list[strategy_name]
            data_set = keyed_data_sets[size_code]
            logger.info(
                "Working on %d of %d" %
                (index, len(itinerary)))
            logger.info(f"Working on {challenge_method_registration.strategy_name} "
                        f"for {data_set.data_description.num_source_rows}")
            try:
                match sectional_run_one_itinerary_step(
                    args=args,
                    challenge_method_registration=challenge_method_registration,
                    data_set=data_set,
                ):
                    case RunResultBase() as run_result:
                        if not data_set.data_description.debugging_only:
                            file.write_run_result(
                                challenge_method_registration=challenge_method_registration,
                                run_result=run_result,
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


def sectional_run_one_itinerary_step(
        args: Arguments,
        challenge_method_registration: SectionalChallengeMethodPythonSingleThreadedRegistration,
        data_set: SectionalDataSetPyST,
) -> SectionalRunResult | tuple[Literal["infeasible"], str]:
    startedTime = time.time()
    concrete_students_df: pd.DataFrame
    match challenge_method_registration.delegate(
        data_set=data_set,
        exec_params=args.exec_params,
    ):
        case "infeasible", reason:
            return "infeasible", reason
        case pd.DataFrame() as df:
            concrete_students_df = df
            finishedTime = time.time()
        case list() as concrete_students:
            finishedTime = time.time()
            concrete_students_df = make_pd_dataframe_from_list_of_named_tuples(
                concrete_students,
                row_type=StudentSummary,
            )
        case _:
            raise ValueError("Unexpected return type")
    error_message = sectional_verify_correctness(
        data_set,
        concrete_students_df,
    )
    status = "success" if error_message is None else "failure"
    if error_message is not None:
        logger.error("sectional_verify_correctness returned", error_message)
    data_description = data_set.data_description
    result = SectionalRunResult(
        status=status,
        num_source_rows=data_description.num_source_rows,
        section_maximum=data_set.section_maximum,
        elapsed_time=finishedTime - startedTime,
        num_output_rows=len(concrete_students_df),
        finished_at=dt.datetime.now().isoformat(),
    )
    logger.info("%s Took %f secs" % (challenge_method_registration.strategy_name, finishedTime - startedTime))
    return result


def update_challenge_registration():
    result_file_path = construct_result_file_path(SectionalPythonSTRunResultFileWriter.RUN_LOG_FILE_NAME)
    update_challenge_strategy_registration_single_repo(
        language=LANGUAGE,
        engine=ENGINE,
        challenge=CHALLENGE,
        registration=ChallengeResultLogFileRegistration(
            result_file_path={TESTING_ENVIRONMENT: result_file_path.as_posix()},
            regressor_column_name=SectionalDataSetDescription.regressor_field_name(),
            elapsed_time_column_name=ELAPSED_TIME_COLUMN_NAME,
            expected_regressor_values=[
                x.regressor_value
                for x in DATA_SIZE_LIST_SECTIONAL_MAXIMAL
                if not x.debugging_only
            ],
            strategies=[
                ChallengeStrategyRegistration(
                    language=LANGUAGE,
                    engine=ENGINE,
                    challenge=CHALLENGE,
                    interface=x.interface,
                    strategy_name=x.strategy_name,
                    numerical_tolerance=NumericalToleranceExpectations.NOT_APPLICABLE.value,
                    requires_gpu=x.requires_gpu,
                    infeasible_beyond_regressor_value=x.infeasible_beyond_regressor_value,
                    infeasible_reason=x.infeasible_reason,
                )
                for x in SECTIONAL_STRATEGY_REGISTRY_PYTHON_SINGLE_THREADED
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
            strategy_registry=SECTIONAL_STRATEGY_REGISTRY_PYTHON_SINGLE_THREADED,
            data_sizes=DATA_SIZE_LIST_SECTIONAL_MAXIMAL,
        ),
    )
    if args.planning_only:
        print_planned_itinerary(itinerary)
        return
    do_test_runs(args, itinerary)
    logger.info("Done!")


CHALLENGE_RUNNER = ChallengeRunner(
    module_name=__name__,
    challenge=CHALLENGE,
    strategy_registry=SECTIONAL_STRATEGY_REGISTRY_PYTHON_SINGLE_THREADED,
    data_sizes_maximal=DATA_SIZE_LIST_SECTIONAL_MAXIMAL,
    data_sizes_minimal=DATA_SIZE_LIST_SECTIONAL_MINIMAL,
    run_log_file_name=SectionalPythonSTRunResultFileWriter.RUN_LOG_FILE_NAME,
    parse_args=parse_args,
    main=main,
)


if __name__ == "__main__":
    setup_logging()
    try:
        main()
    except KeyboardInterrupt:
        logger.warning("Interrupted!")
