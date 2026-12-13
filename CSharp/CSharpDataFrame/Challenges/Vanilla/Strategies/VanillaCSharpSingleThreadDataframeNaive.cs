namespace CSharpDataFrame.Challenges.Vanilla.Strategies;

using System.Linq;
using CSharpDataFrame.Challenges.SixFieldTestData.SixTestDataTypes;
using CSharpDataFrame.SharedBetweenChallenges.CommonTypes;
using CSharpDataFrame.Utilities;
using Microsoft.Data.Analysis;

public record VanillaCSharpSingleThreadDataframeNaive : VanillaChallengeMethod
{
    public static VanillaCSharpSingleThreadDataframeNaive Instance { get; }
        = new VanillaCSharpSingleThreadDataframeNaive();
    private VanillaCSharpSingleThreadDataframeNaive(
    ) : base(
        strategyName: nameof(VanillaCSharpSingleThreadDataframeNaive),
        engine: CalcEngine.DATA_FRAME,
        solutionInterface: CSharpSolutionInterface.MSFT_DATA_FRAME,
        requiresGpu: false,
        numericalTolerance: NumericalToleranceExpectations.SIMPLE_SUM
    )
    { }

    public override VanillaGroupResult[] Calculate(DataPoint[] rows, SixTestExecutionParameters execParams)
    {
        var df = new DataFrame(
            new Int64DataFrameColumn("key", rows.Select(r => StatisticsHelpers.GroupKey(r.Grp, r.SubGrp))),
            new DoubleDataFrameColumn("C", rows.Select(r => (double)r.C)),
            new DoubleDataFrameColumn("D", rows.Select(r => (double)r.D)),
            new DoubleDataFrameColumn("E", rows.Select(r => (double)r.E)),
            new DoubleDataFrameColumn("E2", rows.Select(r => (double)r.E * r.E))
        );
        var grouped = df.GroupBy<long>("key");
        var mean = grouped.Mean("C", "E", "E2");
        var max = grouped.Max("D");

        var keys = (PrimitiveDataFrameColumn<long>)mean.Columns["key"];
        var meanC = (PrimitiveDataFrameColumn<double>)mean.Columns["C"];
        var meanE = (PrimitiveDataFrameColumn<double>)mean.Columns["E"];
        var meanE2 = (PrimitiveDataFrameColumn<double>)mean.Columns["E2"];
        var maxKeys = (PrimitiveDataFrameColumn<long>)max.Columns["key"];
        var maxD = (PrimitiveDataFrameColumn<double>)max.Columns["D"];
        var maxByKey = Enumerable.Range(0, (int)maxKeys.Length).ToDictionary(i => maxKeys[i]!.Value, i => maxD[i]!.Value);

        return Enumerable.Range(0, (int)keys.Length).Select(i =>
        {
            long key = keys[i]!.Value;
            double v = meanE2[i]!.Value - meanE[i]!.Value * meanE[i]!.Value;
            return new VanillaGroupResult(
                StatisticsHelpers.GrpOf(key), StatisticsHelpers.SubGrpOf(key),
                meanC[i]!.Value, maxByKey[key], v, v);
        }).ToArray();
    }
}
