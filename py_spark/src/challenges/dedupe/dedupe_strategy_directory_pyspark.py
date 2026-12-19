from spark_agg_methods_common_python.perf_test_common import CalcEngine, SolutionInterfacePySpark, SolutionLanguage
from spark_agg_methods_common_python.utils.inspection import name_of_function
from src.challenges.dedupe.dedupe_test_data_types_pyspark import DedupeChallengeMethodPythonPysparkRegistration
from src.challenges.dedupe.strategies.using_pyspark.dedupe_pyspark_df_nested_pandas import (
    dedupe_pyspark_df_nested_pandas,
)
from src.challenges.dedupe.strategies.using_pyspark.dedupe_pyspark_df_nested_python import (
    dedupe_pyspark_df_nested_python,
)
from src.challenges.dedupe.strategies.using_pyspark.dedupe_pyspark_df_nested_w_col import dedupe_pyspark_df_nested_w_col
from src.challenges.dedupe.strategies.using_pyspark.dedupe_pyspark_df_window import dedupe_pyspark_df_window
from src.challenges.dedupe.strategies.using_pyspark.dedupe_pyspark_rdd_grp import dedupe_pyspark_rdd_grp
from src.challenges.dedupe.strategies.using_pyspark.dedupe_pyspark_rdd_map_part import dedupe_pyspark_rdd_map_part
from src.challenges.dedupe.strategies.using_pyspark.dedupe_pyspark_rdd_reduce import dedupe_pyspark_rdd_reduce

DEDUPE_STRATEGY_REGISTRY_PYSPARK: list[DedupeChallengeMethodPythonPysparkRegistration] = [
    DedupeChallengeMethodPythonPysparkRegistration(
        strategy_name_2018="dedupe_pandas",
        strategy_name_2023="dedupe_pyspark_df_nested_pandas",
        strategy_name=name_of_function(dedupe_pyspark_df_nested_pandas),
        language=SolutionLanguage.PYTHON,
        engine=CalcEngine.PYSPARK,
        interface=SolutionInterfacePySpark.PYSPARK_DATAFRAME_PANDAS,
        requires_gpu=False,
        infeasible_beyond_regressor_value=102000,
        infeasible_reason="Unknown reason",
        delegate=dedupe_pyspark_df_nested_pandas,
    ),
    DedupeChallengeMethodPythonPysparkRegistration(
        strategy_name_2018="dedupe_fluent_nested_python",
        strategy_name_2023="dedupe_pyspark_df_nested_python",
        strategy_name=name_of_function(dedupe_pyspark_df_nested_python),
        language=SolutionLanguage.PYTHON,
        engine=CalcEngine.PYSPARK,
        interface=SolutionInterfacePySpark.PYSPARK_DATAFRAME_FLUENT,
        requires_gpu=False,
        infeasible_beyond_regressor_value=None,
        infeasible_reason=None,
        delegate=dedupe_pyspark_df_nested_python,
    ),
    DedupeChallengeMethodPythonPysparkRegistration(
        strategy_name_2018="dedupe_fluent_nested_withCol",
        strategy_name_2023="dedupe_pyspark_df_nested_w_col",
        strategy_name=name_of_function(dedupe_pyspark_df_nested_w_col),
        language=SolutionLanguage.PYTHON,
        engine=CalcEngine.PYSPARK,
        interface=SolutionInterfacePySpark.PYSPARK_DATAFRAME_FLUENT,
        requires_gpu=False,
        infeasible_beyond_regressor_value=50200,
        infeasible_reason="Unknown reason",
        delegate=dedupe_pyspark_df_nested_w_col,
    ),
    DedupeChallengeMethodPythonPysparkRegistration(
        strategy_name_2018="dedupe_fluent_windows",
        strategy_name_2023="dedupe_pyspark_df_window",
        strategy_name=name_of_function(dedupe_pyspark_df_window),
        language=SolutionLanguage.PYTHON,
        engine=CalcEngine.PYSPARK,
        interface=SolutionInterfacePySpark.PYSPARK_DATAFRAME_FLUENT,
        requires_gpu=False,
        infeasible_beyond_regressor_value=50200,
        infeasible_reason="Takes more than 25 minutes at 60k and above",
        delegate=dedupe_pyspark_df_window,
    ),
    DedupeChallengeMethodPythonPysparkRegistration(
        strategy_name_2018="dedupe_rdd_groupby",
        strategy_name_2023="dedupe_pyspark_rdd_grp",
        strategy_name=name_of_function(dedupe_pyspark_rdd_grp),
        language=SolutionLanguage.PYTHON,
        engine=CalcEngine.PYSPARK,
        interface=SolutionInterfacePySpark.PYSPARK_RDD,
        requires_gpu=False,
        infeasible_beyond_regressor_value=102000,
        infeasible_reason="Unknown reason",
        delegate=dedupe_pyspark_rdd_grp,
    ),
    DedupeChallengeMethodPythonPysparkRegistration(
        strategy_name_2018="dedupe_rdd_mappart",
        strategy_name_2023="dedupe_pyspark_rdd_map_part",
        strategy_name=name_of_function(dedupe_pyspark_rdd_map_part),
        language=SolutionLanguage.PYTHON,
        engine=CalcEngine.PYSPARK,
        interface=SolutionInterfacePySpark.PYSPARK_RDD,
        requires_gpu=False,
        infeasible_beyond_regressor_value=None,
        infeasible_reason=None,
        delegate=dedupe_pyspark_rdd_map_part,
    ),
    DedupeChallengeMethodPythonPysparkRegistration(
        strategy_name_2018="dedupe_rdd_reduce",
        strategy_name_2023="dedupe_pyspark_rdd_reduce",
        strategy_name=name_of_function(dedupe_pyspark_rdd_reduce),
        language=SolutionLanguage.PYTHON,
        engine=CalcEngine.PYSPARK,
        interface=SolutionInterfacePySpark.PYSPARK_RDD,
        requires_gpu=False,
        infeasible_beyond_regressor_value=None,
        infeasible_reason=None,
        delegate=dedupe_pyspark_rdd_reduce,
    ),
]
