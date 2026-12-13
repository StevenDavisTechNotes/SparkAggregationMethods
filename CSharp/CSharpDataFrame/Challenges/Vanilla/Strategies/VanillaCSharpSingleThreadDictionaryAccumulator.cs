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

public record VanillaCSharpSingleThreadDictionaryAccumulator : VanillaChallengeMethod
{
    public static VanillaCSharpSingleThreadDictionaryAccumulator Instance { get; } = new VanillaCSharpSingleThreadDictionaryAccumulator();
    private VanillaCSharpSingleThreadDictionaryAccumulator(
    ) : base(
        strategyName: nameof(VanillaCSharpSingleThreadDictionaryAccumulator),
        engine: CalcEngine.NATIVE,
        solutionInterface: CSharpSolutionInterface.NONE,
        requiresGpu: false,
        numericalTolerance: NumericalToleranceExpectations.SIMPLE_SUM
    )
    { }

    public override VanillaGroupResult[] Calculate(DataPoint[] rows, SixTestExecutionParameters execParams)
    {
        var totals = new Dictionary<long, SumsAccumulator>();
        foreach (var p in rows)
        {
            ref var acc = ref CollectionsMarshal.GetValueRefOrAddDefault(
                totals, StatisticsHelpers.GroupKey(p.Grp, p.SubGrp), out _);
            acc.Add(p);
        }
        return totals.Select(kv => StatisticsHelpers.ResultFromSums(kv.Key, kv.Value)).ToArray();
    }
}
