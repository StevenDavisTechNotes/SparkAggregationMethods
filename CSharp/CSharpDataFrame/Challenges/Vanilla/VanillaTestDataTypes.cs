namespace CSharpDataFrame.Challenges.Vanilla;

using CSharpDataFrame.Challenges.SixFieldTestData.SixTestDataTypes;

public class VanillaDataSetDescription : SixTestDataSetDescription
{
    public VanillaDataSetDescription(
        bool debuggingOnly, int numGrp1, int numGrp2, int pointsPerIndex, string sizeCode
    ) : base(debuggingOnly, numGrp1, numGrp2, pointsPerIndex, sizeCode)
    { }

    public override string RegressorFieldName => "num_source_rows";
    public override int RegressorValue => NumSourceRows;

    public static readonly VanillaDataSetDescription[] DataSizeListVanillaMaximal =
        new (int scale, string code)[]
        {
            (1, "3_3_1"),
            (10, "3_3_10"),
            (100, "3_3_100"),
            (1_000, "3_3_1k"),
            (10_000, "3_3_10k"),
            (100_000, "3_3_100k"),
            (1_000_000, "3_3_1m"),
            (10_000_000, "3_3_10m"),
        }
        .Select(x => new VanillaDataSetDescription(false, 3, 3, x.scale, x.code))
        .ToArray();
}
