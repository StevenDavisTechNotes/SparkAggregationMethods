#!python
# usage: uv run python -O -m src.challenges.bilevel.bilevel_runner_pyspark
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
from spark_agg_methods_common_python.challenges.bilevel.bilevel_record_runs import (
    BilevelPythonRunResultFileWriter, BilevelRunResult,
)
from spark_agg_methods_common_python.challenges.bilevel.bilevel_test_data_types import (
    BILEVEL_RESULT_COLUMNS, DATA_SIZE_LIST_BILEVEL_MAXIMAL, DATA_SIZE_LIST_BILEVEL_MINIMAL, BilevelDataSetDescription,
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
from src.challenges.bilevel.bilevel_strategy_directory_pyspark import BILEVEL_STRATEGY_REGISTRY_PYSPARK
from src.challenges.six_field_test_data.six_runner_base_pyspark import (
    six_run_one_step_in_pyspark_itinerary, six_spark_config_base,
)
from src.challenges.six_field_test_data.six_test_data_for_pyspark import (
    SixFieldDataSetPyspark, six_prepare_data_set_pyspark,
)
from src.utils.tidy_session_pyspark import TidySparkSession

logger = logging.getLogger(__name__)


LANGUAGE = SolutionLanguage.PYTHON
ENGINE = CalcEngine.PYSPARK
CHALLENGE = Challenge.BILEVEL


@dataclass(frozen=True)
class BilevelDataSetWAnswerPyspark(SixFieldDataSetPyspark):
    answer: pd.DataFrame


@dataclass(frozen=True)
class Arguments(RunnerArgumentsBase):
    exec_params: SixTestExecutionParameters


def parse_args() -> Arguments:
    sizes_max = [x.size_code for x in DATA_SIZE_LIST_BILEVEL_MAXIMAL]
    sizes_min = [x.size_code for x in DATA_SIZE_LIST_BILEVEL_MINIMAL]
    strategy_names = sorted(x.strategy_name for x in BILEVEL_STRATEGY_REGISTRY_PYSPARK)

    parser = argparse.ArgumentParser()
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
        spark_session: TidySparkSession,
) -> list[BilevelDataSetWAnswerPyspark]:
    data_sets = [
        BilevelDataSetWAnswerPyspark(
            data_description=size,
            data=six_prepare_data_set_pyspark(
                spark_session=spark_session,
                exec_params=args.exec_params,
                data_description=size,
            ),
            answer=fetch_six_data_set_answer(
                CHALLENGE,
                size,
                spark_logger=spark_session.logger,
            ),
        )
        for size in DATA_SIZE_LIST_BILEVEL_MAXIMAL
        if size.size_code in args.sizes
    ]
    return data_sets


class BilevelPysparkRunResultFileWriter(BilevelPythonRunResultFileWriter):
    RUN_LOG_FILE_NAME: str = "bilevel_pyspark_runs.csv"

    def __init__(self):
        super().__init__(
            engine=ENGINE,
            log_file_name=__class__.RUN_LOG_FILE_NAME,
        )


def do_test_runs(
        args: Arguments,
        itinerary: list[tuple[str, str]],
        spark_session: TidySparkSession
) -> None:
    logger = spark_session.logger
    num_itinerary_stops = len(itinerary)
    if num_itinerary_stops == 0:
        logger.info("No runs to execute.")
        return
    keyed_implementation_list = {
        x.strategy_name: x for x in BILEVEL_STRATEGY_REGISTRY_PYSPARK}
    keyed_data_sets = {x.data_description.size_code: x for x in prepare_data_sets(
        args=args,
        spark_session=spark_session,
    )}
    with BilevelPysparkRunResultFileWriter() as file:
        for index, (strategy_name, size_code) in enumerate(itinerary):
            challenge_method_registration = keyed_implementation_list[strategy_name]
            data_set = keyed_data_sets[size_code]
            logger.info(
                "Step {index}/{out_of}: {strategy} for {size_code}"
                .format(
                    index=index, out_of=num_itinerary_stops,
                    strategy=challenge_method_registration.strategy_name,
                    size_code=data_set.data_description.size_code))
            try:
                match six_run_one_step_in_pyspark_itinerary(
                    challenge_method_registration=challenge_method_registration,
                    challenge=CHALLENGE,
                    correct_answer=data_set.answer,
                    data_set=data_set,
                    exec_params=args.exec_params,
                    result_columns=BILEVEL_RESULT_COLUMNS,
                    spark_session=spark_session,
                ):
                    case RunResultBase() as run_result:
                        if not data_set.data_description.debugging_only:
                            file.write_run_result(
                                challenge_method_registration=challenge_method_registration,
                                run_result=BilevelRunResult(
                                    num_source_rows=data_set.data_description.num_source_rows,
                                    elapsed_time=run_result.elapsed_time,
                                    num_output_rows=run_result.num_output_rows,
                                    relative_cardinality_between_groupings=(
                                        data_set.data_description.relative_cardinality_between_groupings
                                    ),
                                    finished_at=run_result.finished_at,
                                ))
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
    result_file_path = construct_result_file_path(BilevelPysparkRunResultFileWriter.RUN_LOG_FILE_NAME)
    update_challenge_strategy_registration_single_repo(
        language=LANGUAGE,
        engine=ENGINE,
        challenge=CHALLENGE,
        registration=ChallengeResultLogFileRegistration(
            result_file_path={TESTING_ENVIRONMENT: result_file_path.as_posix()},
            regressor_column_name=BilevelDataSetDescription.regressor_field_name(),
            elapsed_time_column_name=ELAPSED_TIME_COLUMN_NAME,
            expected_regressor_values=[
                x.regressor_value
                for x in DATA_SIZE_LIST_BILEVEL_MAXIMAL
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
                for x in BILEVEL_STRATEGY_REGISTRY_PYSPARK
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
            strategy_registry=BILEVEL_STRATEGY_REGISTRY_PYSPARK,
            data_sizes=DATA_SIZE_LIST_BILEVEL_MAXIMAL,
        ),
    )
    if args.planning_only:
        print_planned_itinerary(itinerary)
        return
    if args.num_runs == 0:
        logger.info("--runs 0: registry updated, skipping Spark session")
        return
    with TidySparkSession(
        config_dict=six_spark_config_base(
            exec_params=args.exec_params,
        ),
        enable_hive_support=False,
    ) as spark_session:
        do_test_runs(
            args=args,
            itinerary=itinerary,
            spark_session=spark_session,
        )
    logger.info("Done!")


CHALLENGE_RUNNER = ChallengeRunner(
    module_name=__name__,
    challenge=CHALLENGE,
    strategy_registry=BILEVEL_STRATEGY_REGISTRY_PYSPARK,
    data_sizes_maximal=DATA_SIZE_LIST_BILEVEL_MAXIMAL,
    data_sizes_minimal=DATA_SIZE_LIST_BILEVEL_MINIMAL,
    run_log_file_name=BilevelPysparkRunResultFileWriter.RUN_LOG_FILE_NAME,
    parse_args=parse_args,
    main=main,
)


if __name__ == "__main__":
    setup_logging()
    try:
        main()
    except KeyboardInterrupt:
        logger.warning("Interrupted!")
