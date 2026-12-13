namespace CSharpDataFrame.Challenges.Vanilla;

using CSharpDataFrame.Challenges.SixFieldTestData.SixTestDataTypes;
using CSharpDataFrame.SharedBetweenChallenges.CommonTypes;

/// <summary>One output row of the vanilla challenge; variances are population variances.</summary>
public record VanillaGroupResult(
    int Grp,
    int SubGrp,
    double MeanOfC,
    double MaxOfD,
    double VarOfE,
    double VarOfE2
);

/// <summary>A vanilla strategy: group by (Grp, SubGrp), then mean(C), max(D), var(E).</summary>
public abstract record VanillaChallengeMethod : SixTestDataChallengeMethod
{
    protected VanillaChallengeMethod(
        string strategyName,
        CalcEngine engine,
        CSharpSolutionInterface solutionInterface,
        bool requiresGpu,
        double numericalTolerance
    ) : base(strategyName, engine, solutionInterface, requiresGpu, numericalTolerance)
    { }

    public abstract VanillaGroupResult[] Calculate(DataPoint[] rows, SixTestExecutionParameters execParams);
}
