namespace CSharpDataFrame.SharedBetweenChallenges.CommonTypes;

using System.ComponentModel;
using System.Reflection;
using System.Runtime.InteropServices;

static class PerfTestCommonConstants
{
    public const string ELAPSED_TIME_COLUMN_NAME = "elapsed_time";
    /// <summary>Prefix of each line --planning-only prints; perf_test_runner_for_py_all collects them (same literal as PLANNED_STEP_PREFIX in perf_test_common.py).</summary>
    public const string PLANNED_STEP_PREFIX = "Planned step:";
    public const int LOCAL_NUM_EXECUTORS = 5;
    public const int TESTING_YEAR = 2026;

    // Same override as the Python projects; the default matches their temp-folder default.
    public static readonly string LOCAL_TEST_DATA_FILE_LOCATION =
        Environment.GetEnvironmentVariable("SPARK_PERF_TESTING_DATA_LOCATION")
        ?? Path.Combine(Path.GetTempPath(), "spark_test_data");

    /// <summary>Keeps results from different environments apart: "windows" or "wsl".</summary>
    public static readonly string TESTING_ENVIRONMENT = DetectEnvironment();

    private static string DetectEnvironment()
    {
        if (OperatingSystem.IsWindows())
        {
            return "windows";
        }
        if (OperatingSystem.IsLinux()
            && File.ReadAllText("/proc/sys/kernel/osrelease").Contains("microsoft", StringComparison.OrdinalIgnoreCase))
        {
            return "wsl";
        }
        throw new PlatformNotSupportedException($"Unsupported environment: {RuntimeInformation.OSDescription}");
    }

    public static string ConstructResultFilePath(string fileName)
        => Path.Combine("results", TESTING_YEAR.ToString(), TESTING_ENVIRONMENT, fileName);
}

public static class EnumDescriptionExtensions
{
    /// <summary>The [Description] text, which is the value the shared result files use.</summary>
    public static string Describe(this Enum value)
        => value.GetType().GetField(value.ToString())!.GetCustomAttribute<DescriptionAttribute>()?.Description
            ?? value.ToString();
}

public enum SolutionLanguage
{
    [Description("csharp")]
    CSHARP
}

public enum CalcEngine
{
    [Description("parquet")]
    PARQUET_DOT_NET,
    [Description("df")]
    DATA_FRAME,
    [Description("native")]
    NATIVE
    // [Description("c_spark")]
    // SPARK_DOT_NET
}

public enum Challenge
{
    [Description("vanilla")]
    VANILLA,
    [Description("bilevel")]
    BI_LEVEL,
    [Description("conditional")]
    CONDITIONAL,
    [Description("sectional")]
    SECTIONAL,
    [Description("dedupe")]
    DEDUPLICATION
}

public enum CSharpSolutionInterface
{
    [Description("invalid")]
    INVALID,
    [Description("parquet_row")]
    PARQUET_ROW_BASED,
    [Description("parquet_column")]
    PARQUET_COLUMN_BASED,
    [Description("msft_data_frame")]
    MSFT_DATA_FRAME,
    [Description("none")]
    NONE
}

public static class NumericalToleranceExpectations
{
    public const double NOT_APPLICABLE = -1.0;
    public const double NUMPY = 1e-12;
    public const double NUMBA = 1e-10;
    public const double SIMPLE_SUM = 1e-11;
}


public record ChallengeMethodBase
{
    public string StrategyName { get; }
    public SolutionLanguage Language { get; }
    public CalcEngine Engine { get; }
    public CSharpSolutionInterface SolutionInterface { get; }
    public bool requires_gpu { get; }

    public ChallengeMethodBase(
        string strategyName,
        SolutionLanguage language,
        CalcEngine engine,
        CSharpSolutionInterface solutionInterface,
        bool requiresGpu
    )
    {
        StrategyName = strategyName ?? throw new ArgumentNullException(nameof(strategyName));
        this.Language = language;
        this.Engine = engine;
        this.SolutionInterface = solutionInterface;
        requires_gpu = requiresGpu;
    }
}

public record ChallengeMethodCSharp : ChallengeMethodBase
{
    public ChallengeMethodCSharp(
        string strategyName,
        CalcEngine engine,
        CSharpSolutionInterface solutionInterface,
        bool requiresGpu
    ) : base(
        strategyName: strategyName,
        language: SolutionLanguage.CSHARP,
        engine: engine,
        solutionInterface: solutionInterface,
        requiresGpu: requiresGpu
        )
    {
    }
}


public abstract class DataSetDescriptionBase
{
    public bool DebuggingOnly { get; }
    public int NumSourceRows { get; }
    public string SizeCode { get; }
    abstract public string RegressorFieldName { get; }
    abstract public int RegressorValue { get; }

    protected DataSetDescriptionBase(
        bool debuggingOnly,
        int numSourceRows,
        string sizeCode
    )
    {
        DebuggingOnly = debuggingOnly;
        NumSourceRows = numSourceRows;
        SizeCode = sizeCode;
    }
}


public record ExecutionParametersBase(
    int DefaultParallelism,
    int NumExecutors
);

public record DedupeExecutionParameters(
    int DefaultParallelism,
    int NumExecutors,
    bool InCloudMode,
    bool CanAssumeNoDupesPerPartition
) : ExecutionParametersBase(DefaultParallelism, NumExecutors);
public record SectionExecutionParameters(
    int DefaultParallelism,
    int NumExecutors
) : ExecutionParametersBase(DefaultParallelism, NumExecutors);
public record SixTestExecutionParameters(
    int DefaultParallelism,
    int NumExecutors
) : ExecutionParametersBase(DefaultParallelism, NumExecutors);


public record RunResultBase(
    int NumSourceRows,
    double ElapsedTime,
    int NumOutputRows,
    string? FinishedAt
);

public record PersistedRunResultBase<TSolutionInterface>(
    int NumSourceRows,
    double ElapsedTime,
    int NumOutputRows,
    string? FinishedAt,
    SolutionLanguage Language,
    CalcEngine Engine,
    TSolutionInterface SolutionInterface,
    string StrategyName
) : RunResultBase(NumSourceRows, ElapsedTime, NumOutputRows, FinishedAt);


/// <param name="NumRuns">Runs per strategy and size; with TopUp, the number of timings each should end up with in the run log, not the number of new runs.</param>
public record RunnerArgumentsBase(
    int NumRuns,
    bool TopUp,
    bool PlanningOnly,
    int? RandomSeed,
    bool Shuffle,
    string[] Sizes,
    string[] StrategyNames
);

/// <param name="NumRuns">Runs per strategy and size; with TopUp, the number of timings each should end up with in the run log, not the number of new runs.</param>
public record GenericArgumentsBase(
    int NumRuns,
    bool TopUp,
    bool PlanningOnly,
    int? RandomSeed,
    bool Shuffle,
    string[] Sizes,
    string[] StrategyNames,
    int? DefaultParallelism,
    int? NumExecutors
);
