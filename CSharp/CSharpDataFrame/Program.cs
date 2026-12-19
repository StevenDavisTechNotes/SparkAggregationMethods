using Microsoft.Extensions.Logging;
using Microsoft.Extensions.DependencyInjection;
using System.CommandLine;
using System.CommandLine.Invocation;
using CSharpDataFrame.SharedBetweenChallenges.CommonTypes;
using System.Text.RegularExpressions;
using CSharpDataFrame.Challenges.Vanilla;

string? DEBUG_ARGUMENTS = null;  // set to a command line string to bypass the real arguments while debugging
using ILoggerFactory factory = LoggerFactory.Create(builder => builder.AddConsole());
ILogger logger = factory.CreateLogger("Program");
logger.LogInformation("Running...");
var serviceProvider =
    new ServiceCollection()
    .AddLogging(options =>
    {
        options.ClearProviders();
        options.AddConsole();
    })
    .AddSingleton<VanillaRunnerCSharpDF>()
    .BuildServiceProvider();

int ActOnArguments()
{
    var argumentsAsString = string.Join(", ", args);
    logger.LogInformation("Arguments: {argumentsAsString}", argumentsAsString);

    var rootCommand = new RootCommand("Performance testing");

    var challengesOption = new Option<string[]>(
        "--challenges",
        getDefaultValue: () => ["vanilla"],
        "Challenges to run");

    var numRunsOption = new Option<int?>(
        "--num-runs",
        "Number of test runs to execute (default 1)");

    var targetNumSamplesOption = new Option<int?>(
        "--target-num-samples",
        "Run only what is missing so that every strategy and size has at least this many timings in the run log");

    var planningOnlyOption = new Option<bool>(
        "--planning-only",
        "Print the planned (strategy, size) steps; run and record nothing");

    var randomSeedOption = new Option<int?>(
        "--random-seed",
        "Random seed for shuffling test cases");

    var shuffleOption = new Option<bool>(
        "--shuffle",
        getDefaultValue: () => true,
        "Whether to shuffle the test cases");

    var sizesOption = new Option<string[]>(
        "--sizes",
        "Data sizes to test");

    var strategiesOption = new Option<string[]>(
        "--strategies",
        "Strategy names to test");

    var defaultParallelismOption = new Option<int?>(
        "--parallelism",
        "Shard the data into this many partitions");

    var numExecutorsOption = new Option<int?>(
        "--num-executors",
        "Number of executors to use");

    foreach (var option in new[] { challengesOption, sizesOption, strategiesOption })
    {
        option.AllowMultipleArgumentsPerToken = true;
    }

    rootCommand.AddOption(challengesOption);
    rootCommand.AddOption(numRunsOption);
    rootCommand.AddOption(targetNumSamplesOption);
    rootCommand.AddOption(planningOnlyOption);
    rootCommand.AddOption(randomSeedOption);
    rootCommand.AddOption(shuffleOption);
    rootCommand.AddOption(sizesOption);
    rootCommand.AddOption(strategiesOption);
    rootCommand.AddOption(defaultParallelismOption);
    rootCommand.AddOption(numExecutorsOption);

    rootCommand.SetHandler(
        context =>
        {
            var challenges = context.ParseResult.GetValueForOption(challengesOption)!;
            var numRuns = context.ParseResult.GetValueForOption(numRunsOption);
            var targetNumSamples = context.ParseResult.GetValueForOption(targetNumSamplesOption);
            var planningOnly = context.ParseResult.GetValueForOption(planningOnlyOption);
            var randomSeed = context.ParseResult.GetValueForOption(randomSeedOption);
            var shuffle = context.ParseResult.GetValueForOption(shuffleOption);
            var sizes = context.ParseResult.GetValueForOption(sizesOption)!;
            var strategies = context.ParseResult.GetValueForOption(strategiesOption)!;
            var defaultParallelism = context.ParseResult.GetValueForOption(defaultParallelismOption);
            var numExecutors = context.ParseResult.GetValueForOption(numExecutorsOption);
            if (numRuns.HasValue && targetNumSamples.HasValue)
                throw new ArgumentException("--num-runs and --target-num-samples cannot be specified together");
            var generic_args = new GenericArgumentsBase(
                NumRuns: targetNumSamples ?? numRuns ?? 1,
                TopUp: targetNumSamples.HasValue,
                PlanningOnly: planningOnly,
                RandomSeed: randomSeed,
                Shuffle: shuffle,
                Sizes: sizes,
                StrategyNames: strategies,
                DefaultParallelism: defaultParallelism ?? 2 * PerfTestCommonConstants.LOCAL_NUM_EXECUTORS,
                NumExecutors: numExecutors ?? PerfTestCommonConstants.LOCAL_NUM_EXECUTORS
            );
            foreach (var challenge in challenges)
            {
                switch (challenge)
                {
                    case "bi_level":
                        throw new NotImplementedException();
                    // serviceProvider
                    // .GetRequiredService<BiLevelRunnerCSharpDF>()
                    // .Main(generic_args);
                    // break;
                    case "conditional":
                        throw new NotImplementedException();
                    // serviceProvider
                    // .GetRequiredService<ConditionalRunnerCSharpDF>()
                    // .Main(generic_args);
                    // break;
                    case "dedupe":
                        throw new NotImplementedException();
                    // serviceProvider
                    // .GetRequiredService<DedupeRunnerCSharpDF>()
                    // .Main(generic_args);
                    // break;
                    case "section":
                        throw new NotImplementedException();
                    // serviceProvider
                    // .GetRequiredService<SectionRunnerCSharpDF>()
                    // .Main(generic_args);
                    // break;
                    case "vanilla":
                        serviceProvider
                        .GetRequiredService<VanillaRunnerCSharpDF>()
                        .Main(generic_args);
                        break;
                    default:
                        throw new ArgumentException($"Unknown challenge {challenge}");
                }
            }
        });
    string[] arguments_to_use;
    if (DEBUG_ARGUMENTS != null)
    {
        var draft = DEBUG_ARGUMENTS.Trim();
        draft = Regex.Replace(draft, @"\s+", " ");
        arguments_to_use = draft.Split(' ');
    }
    else
    {
        arguments_to_use = args;
    }
    return rootCommand.Invoke(arguments_to_use);
}
var exitCode = ActOnArguments();
if (exitCode == 0)
{
    logger.LogInformation("Done");
}
return exitCode;
