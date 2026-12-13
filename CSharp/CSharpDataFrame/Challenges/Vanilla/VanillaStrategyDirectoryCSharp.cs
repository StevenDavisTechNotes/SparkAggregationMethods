namespace CSharpDataFrame.Challenges.Vanilla;

using CSharpDataFrame.Challenges.Vanilla.Strategies;

public class VanillaStrategyDirectoryCSharp
{
    public VanillaChallengeMethod[] Registry { get; }
    = [
        VanillaCSharpSingleThreadDataframeNaive.Instance,
        VanillaCSharpSingleThreadLinqGroupBy.Instance,
        VanillaCSharpSingleThreadDictionaryAccumulator.Instance,
        VanillaCSharpSingleThreadWelford.Instance,
        VanillaCSharpParallelPartitioned.Instance,
        VanillaCSharpSingleThreadSortScan.Instance,
    ];
}
