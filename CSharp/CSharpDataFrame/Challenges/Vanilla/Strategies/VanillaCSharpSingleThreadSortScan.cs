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

public record VanillaCSharpSingleThreadSortScan : VanillaChallengeMethod
{
    public static VanillaCSharpSingleThreadSortScan Instance { get; } = new VanillaCSharpSingleThreadSortScan();
    private VanillaCSharpSingleThreadSortScan(
    ) : base(
        strategyName: nameof(VanillaCSharpSingleThreadSortScan),
        engine: CalcEngine.NATIVE,
        solutionInterface: CSharpSolutionInterface.NONE,
        requiresGpu: false,
        numericalTolerance: NumericalToleranceExpectations.SIMPLE_SUM
    )
    { }

    public override VanillaGroupResult[] Calculate(DataPoint[] rows, SixTestExecutionParameters execParams)
    {
        var keys = new long[rows.Length];
        for (int i = 0; i < rows.Length; i++)
        {
            keys[i] = StatisticsHelpers.GroupKey(rows[i].Grp, rows[i].SubGrp);
        }
        var sorted = (DataPoint[])rows.Clone();
        Array.Sort(keys, sorted);

        var results = new List<VanillaGroupResult>();
        int start = 0;
        while (start < keys.Length)
        {
            int end = start;
            var acc = new SumsAccumulator();
            while (end < keys.Length && keys[end] == keys[start])
            {
                acc.Add(sorted[end]);
                end++;
            }
            results.Add(StatisticsHelpers.ResultFromSums(keys[start], acc));
            start = end;
        }
        return results.ToArray();
    }
}
