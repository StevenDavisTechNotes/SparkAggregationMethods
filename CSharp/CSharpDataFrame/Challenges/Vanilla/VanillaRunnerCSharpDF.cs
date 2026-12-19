namespace CSharpDataFrame.Challenges.Vanilla;

using System.Diagnostics;
using CSharpDataFrame.Challenges.SixFieldTestData;
using CSharpDataFrame.Challenges.SixFieldTestData.SixTestDataTypes;
using CSharpDataFrame.SharedBetweenChallenges.ChallengeStrategyRegistry;
using CSharpDataFrame.SharedBetweenChallenges.CommonTypes;
using CSharpDataFrame.SharedBetweenChallenges.RunnerTypes;
using Microsoft.Extensions.Logging;

public record VanillaRunnerArguments(
    int NumRuns,
    bool TopUp,
    bool PlanningOnly,
    int? RandomSeed,
    bool Shuffle,
    string[] Sizes,
    string[] StrategyNames,
    SixTestExecutionParameters ExecParams
) : RunnerArgumentsBase(NumRuns, TopUp, PlanningOnly, RandomSeed, Shuffle, Sizes, StrategyNames)
{
    public static VanillaRunnerArguments FromCommandLineArguments(GenericArgumentsBase commandLineArguments)
    {
        return new VanillaRunnerArguments(
            NumRuns: commandLineArguments.NumRuns,
            TopUp: commandLineArguments.TopUp,
            PlanningOnly: commandLineArguments.PlanningOnly,
            RandomSeed: commandLineArguments.RandomSeed,
            Shuffle: commandLineArguments.Shuffle,
            Sizes: commandLineArguments.Sizes,
            StrategyNames: commandLineArguments.StrategyNames,
            ExecParams: new SixTestExecutionParameters(
                commandLineArguments.DefaultParallelism ?? 1,
                commandLineArguments.NumExecutors ?? 1
            )
        );
    }
};

public class VanillaRunnerCSharpDF
{
    private const SolutionLanguage LANGUAGE = SolutionLanguage.CSHARP;
    private const Challenge CHALLENGE = Challenge.VANILLA;

    private readonly ILogger<VanillaRunnerCSharpDF> _logger;
    private readonly VanillaChallengeMethod[] _registry = new VanillaStrategyDirectoryCSharp().Registry;

    public VanillaRunnerCSharpDF(ILogger<VanillaRunnerCSharpDF> logger)
    {
        _logger = logger;
    }

    public void Main(GenericArgumentsBase commandLineArguments)
    {
        UpdateChallengeRegistration();
        var args = VanillaRunnerArguments.FromCommandLineArguments(commandLineArguments);
        DoTestRuns(args);
        var runnerName = this.GetType().Name;
        _logger.LogInformation("Done with {runnerName}", runnerName);
    }

    private static string RunLogFileName(CalcEngine engine) => $"vanilla_csharp_{engine.Describe()}_runs.csv";

    public void UpdateChallengeRegistration()
    {
        foreach (var group in _registry.GroupBy(m => m.Engine))
        {
            ChallengeStrategyRegistry.Update(
                language: LANGUAGE,
                engine: group.Key,
                challenge: CHALLENGE,
                resultFilePath: PerfTestCommonConstants.ConstructResultFilePath(RunLogFileName(group.Key)),
                regressorColumnName: VanillaDataSetDescription.DataSizeListVanillaMaximal[0].RegressorFieldName,
                expectedRegressorValues: VanillaDataSetDescription.DataSizeListVanillaMaximal
                    .Where(x => !x.DebuggingOnly).Select(x => x.RegressorValue),
                strategies: group.Select(m => new ChallengeStrategyRegistration(m, m.NumericalTolerance)));
        }
    }

    public void DoTestRuns(VanillaRunnerArguments args)
    {
        var strategyNames = args.StrategyNames is { Length: > 0 }
            ? args.StrategyNames : _registry.Select(m => m.StrategyName).ToArray();
        var sizeCodes = args.Sizes is { Length: > 0 }
            ? args.Sizes : VanillaDataSetDescription.DataSizeListVanillaMaximal.Select(x => x.SizeCode).ToArray();
        var methods = _registry.ToDictionary(m => m.StrategyName);
        var sizes = VanillaDataSetDescription.DataSizeListVanillaMaximal.ToDictionary(x => x.SizeCode);
        foreach (var name in strategyNames.Where(n => !methods.ContainsKey(n)))
            throw new ArgumentException($"Unknown strategy {name}; choices are {string.Join(", ", methods.Keys)}");
        foreach (var code in sizeCodes.Where(c => !sizes.ContainsKey(c)))
            throw new ArgumentException($"Unknown size {code}; choices are {string.Join(", ", sizes.Keys)}");

        var loggedRuns = new Dictionary<CalcEngine, Dictionary<(string StrategyName, int NumSourceRows), int>>();
        if (args.TopUp)
        {
            foreach (var engine in _registry.Select(m => m.Engine).Distinct())
                loggedRuns[engine] = RunnerBase.CountLoggedRuns(
                    PerfTestCommonConstants.ConstructResultFilePath(RunLogFileName(engine)));
        }
        int NumRunsFor(string strategyName, string sizeCode) => !args.TopUp
            ? args.NumRuns
            : Math.Max(0, args.NumRuns - loggedRuns[methods[strategyName].Engine]
                .GetValueOrDefault((strategyName, sizes[sizeCode].NumSourceRows)));
        var itinerary = RunnerBase.AssembleItinerary(args with { StrategyNames = strategyNames, Sizes = sizeCodes }, NumRunsFor);
        if (itinerary.Length == 0)
        {
            _logger.LogInformation("No runs to execute.");
            return;
        }
        if (args.PlanningOnly)
        {
            foreach (var (strategyName, sizeCode) in itinerary)
                Console.WriteLine($"{PerfTestCommonConstants.PLANNED_STEP_PREFIX} {strategyName} {sizeCode}");
            return;
        }

        var dataSets = itinerary.Select(x => x.sizeCode).Distinct().ToDictionary(
            code => code,
            code =>
            {
                var description = sizes[code];
                _logger.LogInformation("Loading answer for {sizeCode}", code);
                return (
                    Description: description,
                    Answer: SixTestDataLoader.LoadVanillaAnswer(description));
            });

        var writers = new Dictionary<CalcEngine, VanillaRunResultFileWriter>();
        try
        {
            for (int index = 0; index < itinerary.Length; index++)
            {
                var (strategyName, sizeCode) = itinerary[index];
                var method = methods[strategyName];
                var (description, answer) = dataSets[sizeCode];
                _logger.LogInformation("Working on {n} of {total}: {strategy} for {size}",
                    index + 1, itinerary.Length, strategyName, sizeCode);

                var runResult = RunOneStep(method, args.ExecParams, description, answer);
                if (!description.DebuggingOnly)
                {
                    if (!writers.TryGetValue(method.Engine, out var writer))
                    {
                        var logPath = PerfTestCommonConstants.ConstructResultFilePath(RunLogFileName(method.Engine));
                        Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(logPath))!);
                        writer = writers[method.Engine] = new VanillaRunResultFileWriter(method.Engine, logPath);
                    }
                    writer.WriteRunResult(method, runResult);
                }
            }
        }
        finally
        {
            foreach (var writer in writers.Values) writer.Dispose();
        }
    }

    private static VanillaRunResult RunOneStep(
        VanillaChallengeMethod method,
        SixTestExecutionParameters execParams,
        VanillaDataSetDescription description,
        VanillaGroupResult[] correctAnswer)
    {
        // The Parquet read is inside the timer, as in the Python runners.
        var stopwatch = Stopwatch.StartNew();
        var data = SixTestDataLoader.LoadSourceData(description);
        var results = method.Calculate(data, execParams);
        stopwatch.Stop();

        VerifyAnswer(method, description, correctAnswer, results);
        return new VanillaRunResult(
            NumSourceRows: description.NumSourceRows,
            ElapsedTime: stopwatch.Elapsed.TotalSeconds,
            NumOutputRows: results.Length,
            FinishedAt: DateTime.Now.ToString("o"));
    }

    /// <summary>Same rule as the Python runners: max abs difference below tolerance scaled by rows per group.</summary>
    private static void VerifyAnswer(
        VanillaChallengeMethod method,
        VanillaDataSetDescription description,
        VanillaGroupResult[] correctAnswer,
        VanillaGroupResult[] actual)
    {
        if (actual.Length != correctAnswer.Length)
            throw new InvalidOperationException(
                $"{method.StrategyName} returned {actual.Length} rows, expected {correctAnswer.Length}");
        var ordered = actual.OrderBy(r => r.Grp).ThenBy(r => r.SubGrp).ToArray();
        double maxAbsDiff = 0;
        for (int i = 0; i < ordered.Length; i++)
        {
            var (a, e) = (ordered[i], correctAnswer[i]);
            if (a.Grp != e.Grp || a.SubGrp != e.SubGrp)
                throw new InvalidOperationException($"{method.StrategyName} has unexpected group ({a.Grp}, {a.SubGrp})");
            maxAbsDiff = new[]
            {
                maxAbsDiff,
                Math.Abs(a.MeanOfC - e.MeanOfC), Math.Abs(a.MaxOfD - e.MaxOfD),
                Math.Abs(a.VarOfE - e.VarOfE), Math.Abs(a.VarOfE2 - e.VarOfE2),
            }.Max();
        }
        double allowed = method.NumericalTolerance * Math.Max(1.0, description.PointsPerIndex / 1e5);
        if (!(maxAbsDiff < allowed))
            throw new InvalidOperationException(
                $"{method.StrategyName}: abs_diff={maxAbsDiff} >= numerical_tolerance={allowed}");
    }
}
