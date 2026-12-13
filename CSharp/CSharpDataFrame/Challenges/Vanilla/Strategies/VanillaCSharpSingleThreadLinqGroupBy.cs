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

public record VanillaCSharpSingleThreadLinqGroupBy : VanillaChallengeMethod
{
    public static VanillaCSharpSingleThreadLinqGroupBy Instance { get; } = new VanillaCSharpSingleThreadLinqGroupBy();
    private VanillaCSharpSingleThreadLinqGroupBy(
    ) : base(
        strategyName: nameof(VanillaCSharpSingleThreadLinqGroupBy),
        engine: CalcEngine.NATIVE,
        solutionInterface: CSharpSolutionInterface.NONE,
        requiresGpu: false,
        numericalTolerance: NumericalToleranceExpectations.SIMPLE_SUM
    )
    { }

    public override VanillaGroupResult[] Calculate(DataPoint[] rows, SixTestExecutionParameters execParams)
    {
        return rows
            .GroupBy(r => StatisticsHelpers.GroupKey(r.Grp, r.SubGrp))
            .Select(g =>
            {
                double meanE = g.Average(x => (double)x.E);
                double varE = g.Average(x => ((double)x.E - meanE) * ((double)x.E - meanE));
                return new VanillaGroupResult(
                    g.First().Grp, g.First().SubGrp,
                    g.Average(x => (double)x.C), g.Max(x => (double)x.D), varE, varE);
            })
            .ToArray();
    }
}
