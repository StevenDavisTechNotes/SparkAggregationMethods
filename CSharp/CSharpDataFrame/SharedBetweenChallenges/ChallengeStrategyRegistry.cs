namespace CSharpDataFrame.SharedBetweenChallenges.ChallengeStrategyRegistry;

using System.Text.Json;
using System.Text.Json.Nodes;
using CSharpDataFrame.SharedBetweenChallenges.CommonTypes;

public record ChallengeStrategyRegistration(
    ChallengeMethodBase Method,
    double NumericalTolerance
);

/// <summary>
/// Maintains results/&lt;year&gt;/challenge_strategy_registration.json in the same shape the Python
/// projects write: language -> engine -> challenge -> registration.
/// </summary>
public static class ChallengeStrategyRegistry
{
    public static readonly string RegistryFilePath = Path.Combine(
        "results", PerfTestCommonConstants.TESTING_YEAR.ToString(), "challenge_strategy_registration.json");

    private static readonly JsonSerializerOptions WriteOptions = new() { WriteIndented = true, IndentSize = 4 };

    public static void Update(
        SolutionLanguage language,
        CalcEngine engine,
        Challenge challenge,
        string resultFilePath,
        string regressorColumnName,
        IEnumerable<int> expectedRegressorValues,
        IEnumerable<ChallengeStrategyRegistration> strategies)
    {
        var root = File.Exists(RegistryFilePath)
            ? JsonNode.Parse(File.ReadAllText(RegistryFilePath))!.AsObject()
            : new JsonObject();
        var engines = GetOrAddObject(root, language.Describe());
        var challenges = GetOrAddObject(engines, engine.Describe());

        // keep the result files other environments registered
        var resultFilePaths = challenges[challenge.Describe()]?["result_file_path"]?.DeepClone().AsObject() ?? new JsonObject();
        resultFilePaths[PerfTestCommonConstants.TESTING_ENVIRONMENT] = resultFilePath.Replace('\\', '/');

        challenges[challenge.Describe()] = new JsonObject
        {
            ["result_file_path"] = resultFilePaths,
            ["regressor_column_name"] = regressorColumnName,
            ["elapsed_time_column_name"] = PerfTestCommonConstants.ELAPSED_TIME_COLUMN_NAME,
            ["strategies"] = new JsonArray(strategies.Select(s => (JsonNode)new JsonObject
            {
                ["language"] = s.Method.Language.Describe(),
                ["engine"] = s.Method.Engine.Describe(),
                ["challenge"] = challenge.Describe(),
                ["interface"] = s.Method.SolutionInterface.Describe(),
                ["strategy_name"] = s.Method.StrategyName,
                ["numerical_tolerance"] = s.NumericalTolerance,
                ["requires_gpu"] = s.Method.requires_gpu,
                // no C# strategy has a data size it cannot run
                ["infeasible_beyond_regressor_value"] = null,
                ["infeasible_reason"] = null,
            }).ToArray()),
            ["expected_regressor_values"] = new JsonArray(expectedRegressorValues.Select(v => (JsonNode)v).ToArray()),
        };

        Directory.CreateDirectory(Path.GetDirectoryName(RegistryFilePath)!);
        File.WriteAllText(RegistryFilePath, root.ToJsonString(WriteOptions) + "\n");
    }

    private static JsonObject GetOrAddObject(JsonObject parent, string key)
    {
        if (parent[key] is not JsonObject child)
        {
            child = new JsonObject();
            parent[key] = child;
        }
        return child;
    }
}
