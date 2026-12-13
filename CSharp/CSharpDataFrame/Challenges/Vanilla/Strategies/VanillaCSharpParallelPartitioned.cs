namespace CSharpDataFrame.Challenges.Vanilla.Strategies;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading.Tasks;
using System.Collections.Concurrent;
using CSharpDataFrame.Challenges.SixFieldTestData.SixTestDataTypes;
using CSharpDataFrame.SharedBetweenChallenges.CommonTypes;
using CSharpDataFrame.Utilities;

public record VanillaCSharpParallelPartitioned : VanillaChallengeMethod
{
    public static VanillaCSharpParallelPartitioned Instance { get; } = new VanillaCSharpParallelPartitioned();
    private VanillaCSharpParallelPartitioned(
    ) : base(
        strategyName: nameof(VanillaCSharpParallelPartitioned),
        engine: CalcEngine.NATIVE,
        solutionInterface: CSharpSolutionInterface.NONE,
        requiresGpu: false,
        numericalTolerance: NumericalToleranceExpectations.SIMPLE_SUM
    )
    { }

    public override VanillaGroupResult[] Calculate(DataPoint[] rows, SixTestExecutionParameters execParams)
    {
        var partials = new ConcurrentBag<Dictionary<long, SumsAccumulator>>();
        var options = new ParallelOptions { MaxDegreeOfParallelism = Math.Max(1, execParams.DefaultParallelism) };
        Parallel.ForEach(
            Partitioner.Create(0, rows.Length, SixFieldTestDataConstants.TARGET_PARQUET_BATCH_SIZE),
            options,
            range =>
            {
                var local = new Dictionary<long, SumsAccumulator>();
                for (int i = range.Item1; i < range.Item2; i++)
                {
                    var p = rows[i];
                    ref var acc = ref CollectionsMarshal.GetValueRefOrAddDefault(
                        local, StatisticsHelpers.GroupKey(p.Grp, p.SubGrp), out _);
                    acc.Add(p);
                }
                partials.Add(local);
            });

        var merged = new Dictionary<long, SumsAccumulator>();
        foreach (var local in partials)
        {
            foreach (var (key, value) in local)
            {
                ref var acc = ref CollectionsMarshal.GetValueRefOrAddDefault(merged, key, out _);
                acc.Merge(value);
            }
        }
        return merged.Select(kv => StatisticsHelpers.ResultFromSums(kv.Key, kv.Value)).ToArray();
    }
}
