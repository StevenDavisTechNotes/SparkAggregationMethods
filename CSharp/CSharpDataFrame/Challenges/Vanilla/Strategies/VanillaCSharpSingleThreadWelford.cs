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

public record VanillaCSharpSingleThreadWelford : VanillaChallengeMethod
{
    public static VanillaCSharpSingleThreadWelford Instance { get; } = new VanillaCSharpSingleThreadWelford();
    private VanillaCSharpSingleThreadWelford(
    ) : base(
        strategyName: nameof(VanillaCSharpSingleThreadWelford),
        engine: CalcEngine.NATIVE,
        solutionInterface: CSharpSolutionInterface.NONE,
        requiresGpu: false,
        numericalTolerance: NumericalToleranceExpectations.SIMPLE_SUM
    )
    { }

    public override VanillaGroupResult[] Calculate(DataPoint[] rows, SixTestExecutionParameters execParams)
    {
        var totals = new Dictionary<long, WelfordAccumulator>();
        foreach (var p in rows)
        {
            ref var acc = ref CollectionsMarshal.GetValueRefOrAddDefault(
                totals, StatisticsHelpers.GroupKey(p.Grp, p.SubGrp), out _);
            acc.Add(p);
        }
        return totals.Select(kv => kv.Value.ToResult(kv.Key)).ToArray();
    }
}
