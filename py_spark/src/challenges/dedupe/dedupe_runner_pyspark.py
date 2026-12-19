#!python
# usage: uv run python -O -m src.challenges.dedupe.dedupe_runner_pyspark
# cSpell: ignore wasb, sparkperftesting, Reqs
import argparse
import datetime as dt
import gc
import logging
import time
from dataclasses import dataclass
from functools import reduce
from typing import Literal, cast

import pyspark.sql.functions as func
from pyspark import RDD
from pyspark.sql import DataFrame as PySparkDataFrame
from pyspark.sql import Row
from spark_agg_methods_common_python.challenge_strategy_registry import (
    ChallengeResultLogFileRegistration, ChallengeStrategyRegistration,
    update_challenge_strategy_registration_single_repo,
)
from spark_agg_methods_common_python.challenges.dedupe.dedupe_record_runs import (
    DedupePythonRunResultFileWriter, DedupeRunResult,
)
from spark_agg_methods_common_python.challenges.dedupe.dedupe_test_data_types import (
    DATA_SIZE_LIST_DEDUPE_MAXIMAL, DATA_SIZE_LIST_DEDUPE_MINIMAL, DEDUPE_SOURCE_CODES, DedupeDataSetDescription,
    dedupe_derive_source_test_data_file_paths,
)
from spark_agg_methods_common_python.perf_test_common import (
    ELAPSED_TIME_COLUMN_NAME, TESTING_ENVIRONMENT, CalcEngine, Challenge, NumericalToleranceExpectations,
    RunnerArgumentsBase, SolutionLanguage, assemble_itinerary, construct_result_file_path, declared_infeasible_cells,
    print_planned_itinerary, raise_undeclared_infeasible,
)
from spark_agg_methods_common_python.perf_test_runner_common import ChallengeRunner
from spark_agg_methods_common_python.utils.platform import setup_logging
from spark_agg_methods_common_python.utils.utils import int_divide_round_up
from src.challenges.dedupe.dedupe_strategy_directory_pyspark import DEDUPE_STRATEGY_REGISTRY_PYSPARK
from src.challenges.dedupe.dedupe_test_data_types_pyspark import (
    DedupeChallengeMethodPythonPysparkRegistration, DedupeDataSetPySpark, DedupeExecutionParametersPyspark,
    RecordSparseStruct,
)
from src.challenges.dedupe.domain_logic.dedupe_expected_results_pyspark import verify_correctness
from src.utils.tidy_session_pyspark import TidySparkSession

logger = logging.getLogger(__name__)

LANGUAGE = SolutionLanguage.PYTHON
ENGINE = CalcEngine.PYSPARK
CHALLENGE = Challenge.DEDUPE
MAX_DATA_POINTS_PER_DEDUPE_PYSPARK_PARTITION: int = 10**4


MaximumProcessableSegment = pow(10, 5)


@dataclass(frozen=True)
class Arguments(RunnerArgumentsBase):
    exec_params: DedupeExecutionParametersPyspark


def parse_args() -> Arguments:
    sizes_all = [x.size_code for x in DATA_SIZE_LIST_DEDUPE_MAXIMAL]
    sizes_normal = [x.size_code for x in DATA_SIZE_LIST_DEDUPE_MAXIMAL if not x.debugging_only]
    sizes_min = [x.size_code for x in DATA_SIZE_LIST_DEDUPE_MINIMAL]
    strategy_names = sorted(x.strategy_name for x in DEDUPE_STRATEGY_REGISTRY_PYSPARK)

    parser = argparse.ArgumentParser()
    parser.add_argument("--assume-no-dupes-per-partition", default=True, action=argparse.BooleanOptionalAction)
    parser.add_argument("--cloud-mode", default=False, action=argparse.BooleanOptionalAction)
    parser.add_argument("--random-seed", type=int)
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--size-minimal", default=False, action=argparse.BooleanOptionalAction)
    parser.add_argument("--size", choices=sizes_all, nargs="+")
    parser.add_argument("--shuffle", default=True, action=argparse.BooleanOptionalAction)
    parser.add_argument("--planning-only", default=False, action="store_true")
    parser.add_argument("--strategy", choices=strategy_names, default=strategy_names, nargs="*")
    args = parser.parse_args()

    if args.size is not None:
        sizes = args.size
    elif args.size_minimal:
        sizes = sizes_min
    else:
        sizes = sizes_normal

    in_cloud_mode = args.cloud_mode
    if in_cloud_mode:
        num_executors = 40
        can_assume_no_dupes_per_partition = False
        default_parallelism = 2 * num_executors
    else:
        num_executors = 7
        can_assume_no_dupes_per_partition = args.assume_no_dupes_per_partition
        default_parallelism = 16

    return Arguments(
        num_runs=args.runs,
        random_seed=args.random_seed,
        shuffle=args.shuffle,
        sizes=sizes,
        strategy_names=args.strategy,
        planning_only=args.planning_only,
        exec_params=DedupeExecutionParametersPyspark(
            in_cloud_mode=in_cloud_mode,
            num_executors=num_executors,
            can_assume_no_dupes_per_partition=can_assume_no_dupes_per_partition,
            default_parallelism=default_parallelism,
        ))


def prepare_data_sets(
    data_size_code_list: list[str],
    spark_session: TidySparkSession,
    exec_params: DedupeExecutionParametersPyspark
) -> list[DedupeDataSetPySpark]:
    logger = spark_session.logger
    spark = spark_session.spark

    all_data_sets: list[DedupeDataSetPySpark] = []
    target_data_size_list = [x for x in DATA_SIZE_LIST_DEDUPE_MAXIMAL if x.size_code in data_size_code_list]
    for target_data_size in sorted(target_data_size_list, key=lambda x: x.num_people):
        source_data_file_names = dedupe_derive_source_test_data_file_paths(target_data_size)
        single_source_data_frames: list[PySparkDataFrame] = [
            (spark.read
             .csv(
                 str(source_data_file_names[source_code]),
                 schema=RecordSparseStruct)
             .withColumn("SourceId", func.lit(i_source)))
            for i_source, source_code in enumerate(DEDUPE_SOURCE_CODES)
        ]

        def combine_sources(num: int) -> PySparkDataFrame:
            return reduce(
                lambda dfA, dfB: dfA.union(dfB),
                [single_source_data_frames[i] for i in range(num)]
            )
        quantized_data_sets = {
            2: combine_sources(2),
            3: combine_sources(3),
            6: combine_sources(6),
        }
        if exec_params.can_assume_no_dupes_per_partition is False:
            # then scramble since we cannot assume no duplicates
            quantized_data_sets = {
                k: df.repartition(exec_params.num_executors)
                for k, df in quantized_data_sets.items()
            }
        for df in quantized_data_sets.values():
            df.persist()
        df = quantized_data_sets[target_data_size.num_sources]
        actual_data_size = df.count()
        if actual_data_size != target_data_size.num_source_rows:
            logger.error(
                f"Bad result for {target_data_size.num_people}, "
                f"{target_data_size.num_sources} sources, expected "
                f"{target_data_size.num_source_rows}, got {actual_data_size}!")
            exit(11)
        num_partitions = max(
            exec_params.default_parallelism,
            int_divide_round_up(
                actual_data_size,
                MAX_DATA_POINTS_PER_DEDUPE_PYSPARK_PARTITION))
        all_data_sets.append(DedupeDataSetPySpark(
            data_description=target_data_size,
            grouped_num_partitions=num_partitions,
            source_df=df,
        ))
    return all_data_sets


class DedupePysparkRunResultFileWriter(DedupePythonRunResultFileWriter):
    RUN_LOG_FILE_NAME: str = "dedupe_pyspark_runs.csv"

    def __init__(self):
        super().__init__(
            engine=ENGINE,
            log_file_name=__class__.RUN_LOG_FILE_NAME,
        )


def do_test_runs(
        args: Arguments,
        itinerary: list[tuple[str, str]],
        spark_session: TidySparkSession,
) -> None:
    logger = spark_session.logger
    num_itinerary_stops = len(itinerary)
    if num_itinerary_stops == 0:
        logger.info("No runs to execute.")
        return
    keyed_data_sets = {x.data_description.size_code: x for x in prepare_data_sets(
        data_size_code_list=args.sizes,
        spark_session=spark_session,
        exec_params=args.exec_params,
    )}
    keyed_implementation_list = {
        x.strategy_name: x for x in DEDUPE_STRATEGY_REGISTRY_PYSPARK}
    with DedupePysparkRunResultFileWriter() as file:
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
                match run_one_itinerary_step(
                    args=args,
                    challenge_method_registration=challenge_method_registration,
                    data_set=data_set,
                    spark_session=spark_session,
                ):
                    case DedupeRunResult() as run_result:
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
                        raise ValueError(f"Unexpected result type {type(other)}")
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
            gc.collect()
            time.sleep(0.1)


def run_one_itinerary_step(
        *,
        args: Arguments,
        challenge_method_registration: DedupeChallengeMethodPythonPysparkRegistration,
        data_set: DedupeDataSetPySpark,
        spark_session: TidySparkSession
) -> DedupeRunResult | tuple[Literal["infeasible"], str]:
    exec_params = args.exec_params
    logger = spark_session.logger
    startedTime = time.time()
    success = True
    rdd_out: RDD[Row]
    match challenge_method_registration.delegate(
            spark_session=spark_session,
            exec_params=exec_params,
            data_set=data_set,
    ):
        case RDD() as rdd_row:
            rdd_out = rdd_row
        case PySparkDataFrame() as spark_df:
            rdd_out = cast(RDD[Row], spark_df.rdd)
        case ("infeasible", reason):
            return "infeasible", reason
        case other:
            raise ValueError(
                "{strategy_name} unexpected returned a {other_type}"
                .format(
                    strategy_name=challenge_method_registration.strategy_name,
                    other_type=type(other)
                )
            )
    logger.info(
        "NumPartitions: in vs out "
        f"{cast(RDD[Row], data_set.source_df.rdd).getNumPartitions()} {rdd_out.getNumPartitions()}")
    if rdd_out.getNumPartitions() \
            > max(args.exec_params.default_parallelism,
                  data_set.grouped_num_partitions):
        logger.info(f"{challenge_method_registration.strategy_name} output rdd "
                    f"has {rdd_out.getNumPartitions()} partitions")
        findings = rdd_out.collect()
        logger.info(f"size={len(findings)}!")
        exit(1)
    found_people: list[Row] = rdd_out.collect()
    finished_at = time.time()
    elapsed_time = finished_at - startedTime
    num_people_found = len(found_people)
    success = verify_correctness(
        data_description=data_set.data_description,
        lst=found_people,
        spark_session=spark_session,
    )
    if not success:
        raise ValueError(
            "Got incorrect result for"
            f" {challenge_method_registration.strategy_name}"
            f" on {data_set.data_description.size_code}"
        )
    data_description = data_set.data_description
    result = DedupeRunResult(
        status="success" if success else "failure",
        num_sources=data_description.num_sources,
        num_people_actual=data_description.num_people,
        num_source_rows=data_description.num_source_rows,
        data_size_exponent=data_description.data_size_exponent,
        elapsed_time=elapsed_time,
        num_output_rows=num_people_found,
        num_people_found=num_people_found,
        in_cloud_mode=exec_params.in_cloud_mode,
        can_assume_no_duplicates_per_partition=exec_params.can_assume_no_dupes_per_partition,
        finished_at=dt.datetime.now().isoformat(),
    )
    return result


def update_challenge_registration():
    result_file_path = construct_result_file_path(DedupePysparkRunResultFileWriter.RUN_LOG_FILE_NAME)
    update_challenge_strategy_registration_single_repo(
        language=LANGUAGE,
        engine=ENGINE,
        challenge=CHALLENGE,
        registration=ChallengeResultLogFileRegistration(
            result_file_path={TESTING_ENVIRONMENT: result_file_path.as_posix()},
            regressor_column_name=DedupeDataSetDescription.regressor_field_name(),
            elapsed_time_column_name=ELAPSED_TIME_COLUMN_NAME,
            expected_regressor_values=[
                x.regressor_value
                for x in DATA_SIZE_LIST_DEDUPE_MAXIMAL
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
                for x in DEDUPE_STRATEGY_REGISTRY_PYSPARK
            ]
        ),
    )


def spark_configs(
        default_parallelism: int,
) -> dict[str, str | int]:
    return {
        "spark.default.parallelism": default_parallelism,
        "spark.executor.heartbeatInterval": "3600s",
        "spark.network.timeout": "36000s",
        "spark.port.maxRetries": "1",
        "spark.python.worker.reuse": "false",
        # InferFiltersFromGenerate pushes `size(MergedItems) > 0` below explode(), which
        # re-evaluates the whole chain of Python UDFs and crashes the Python workers.
        "spark.sql.optimizer.excludedRules": "org.apache.spark.sql.catalyst.optimizer.InferFiltersFromGenerate",
        "spark.reducer.maxReqsInFlight": "1",
        "spark.shuffle.io.maxRetries": "10",
        "spark.shuffle.io.retryWait": "60s",
        "spark.sql.execution.arrow.pyspark.enabled": "true",
        "spark.sql.shuffle.partitions": default_parallelism,
        "spark.storage.blockManagerHeartbeatTimeoutMs": "7200s",
    }


def main() -> None:
    logger.info(f"Running {__file__}")
    args = parse_args()
    update_challenge_registration()
    itinerary = assemble_itinerary(
        args,
        declared_infeasible=declared_infeasible_cells(
            strategy_registry=DEDUPE_STRATEGY_REGISTRY_PYSPARK,
            data_sizes=DATA_SIZE_LIST_DEDUPE_MAXIMAL,
        ),
    )
    if args.planning_only:
        print_planned_itinerary(itinerary)
        return
    if args.num_runs == 0:
        logger.info("--runs 0: registry updated, skipping Spark session")
        return
    with TidySparkSession(
        config_dict=spark_configs(args.exec_params.default_parallelism),
        enable_hive_support=args.exec_params.in_cloud_mode,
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
    strategy_registry=DEDUPE_STRATEGY_REGISTRY_PYSPARK,
    data_sizes_maximal=DATA_SIZE_LIST_DEDUPE_MAXIMAL,
    data_sizes_minimal=DATA_SIZE_LIST_DEDUPE_MINIMAL,
    run_log_file_name=DedupePysparkRunResultFileWriter.RUN_LOG_FILE_NAME,
    parse_args=parse_args,
    main=main,
)


if __name__ == "__main__":
    setup_logging()
    try:
        main()
    except KeyboardInterrupt:
        logger.warning("Interrupted!")
