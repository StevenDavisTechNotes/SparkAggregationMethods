namespace CSharpDataFrame.SharedBetweenChallenges.RunnerTypes;

using System.Diagnostics;
using System.Globalization;
using System.Text.RegularExpressions;
using CSharpDataFrame.SharedBetweenChallenges.CommonTypes;

public abstract class RunResultFileWriterBase<TSolutionInterface> : IDisposable
{
    private StreamWriter _file;
    public SolutionLanguage Language { get; }
    public CalcEngine Engine { get; }
    protected readonly Type _persistedRowType;

    protected RunResultFileWriterBase(
        string logFilePath,
        SolutionLanguage language,
        CalcEngine engine,
        Type persistedRowType)
    {
        _file = new StreamWriter(logFilePath, true);
        Language = language;
        Engine = engine;
        _persistedRowType = persistedRowType;
        WriteHeader();
    }

    // Column names match the Python result files so the summarizer can read them.
    private static string ColumnName(string propertyName)
        => propertyName == nameof(PersistedRunResultBase<int>.SolutionInterface)
            ? "interface"
            : Regex.Replace(propertyName, "(?<!^)([A-Z])", "_$1").ToLowerInvariant();

    private static string FormatValue(object? value) => value switch
    {
        null => "",
        Enum e => e.Describe(),
        double d => d.ToString("R", CultureInfo.InvariantCulture),
        _ => value.ToString() ?? ""
    };

    private void WriteHeader()
    {
        var header = " " + string.Join(",",
            _persistedRowType.GetProperties()
            .Select(p => ColumnName(p.Name))
            .OrderBy(n => n, StringComparer.Ordinal)) + ",";

        if (Debugger.IsAttached)
            Console.WriteLine($"Skipping writing header {header}");
        else
        {
            Console.WriteLine($"Writing header {header}");
            _file.WriteLine(header);
        }
    }

    public abstract void WriteRunResult(
        ChallengeMethodBase challengeMethod,
        RunResultBase runResult);

    protected void PersistRunResult(
        PersistedRunResultBase<TSolutionInterface> persistedResultRow)
    {
        var properties = persistedResultRow.GetType().GetProperties()
            .OrderBy(p => ColumnName(p.Name), StringComparer.Ordinal);

        var line = string.Join(",",
            properties.Select(p => FormatValue(p.GetValue(persistedResultRow)))) + ",";

        if (Debugger.IsAttached)
        {
            Console.WriteLine($"Skipping writing line {line}");
        }
        else
        {
            Console.WriteLine($"Writing result {line}");
            _file.WriteLine(line);
            _file.Flush();
        }
    }

    public void Dispose()
    {
        if (_file != null)
        {
            _file.Flush();
            _file.Dispose();
            _file = null!;
        }
        GC.SuppressFinalize(this);
    }
}


public class RunnerBase
{
    /// <summary>Timings already in a run log, per (strategy name, num_source_rows). Header lines start with a blank; result lines never do.</summary>
    public static Dictionary<(string StrategyName, int NumSourceRows), int> CountLoggedRuns(string logFilePath)
    {
        var counts = new Dictionary<(string StrategyName, int NumSourceRows), int>();
        if (!File.Exists(logFilePath))
            return counts;
        var columns = Array.Empty<string>();
        foreach (var line in File.ReadLines(logFilePath))
        {
            if (line.StartsWith(' '))
            {
                columns = line.Trim().Split(',');
                continue;
            }
            if (columns.Length == 0 || !line.Contains(',') || line.StartsWith('#'))
                continue;
            var fields = line.Split(',');
            var nameIndex = Array.IndexOf(columns, "strategy_name");
            var rowsIndex = Array.IndexOf(columns, "num_source_rows");
            if (nameIndex < 0 || rowsIndex < 0 || nameIndex >= fields.Length || rowsIndex >= fields.Length)
                continue;
            if (!int.TryParse(fields[rowsIndex].Trim(), out var numSourceRows))
                continue;
            var key = (fields[nameIndex].Trim(), numSourceRows);
            counts[key] = counts.GetValueOrDefault(key) + 1;
        }
        return counts;
    }

    public static (string strategyName, string sizeCode)[] AssembleItinerary(
        RunnerArgumentsBase args,
        Func<string, string, int> numRunsFor)
    {
        var itinerary = (
            from strategyName in args.StrategyNames
            from sizeCode in args.Sizes
            from run in Enumerable.Range(0, numRunsFor(strategyName, sizeCode))
            select (strategyName, sizeCode)).ToArray();
        var random = args.RandomSeed.HasValue ? new Random(args.RandomSeed.Value) : new Random();
        if (args.Shuffle)
        {
            random.Shuffle(itinerary);
        }

        return itinerary;

    }
}
