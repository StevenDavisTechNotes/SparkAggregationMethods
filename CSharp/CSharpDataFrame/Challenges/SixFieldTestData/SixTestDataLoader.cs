namespace CSharpDataFrame.Challenges.SixFieldTestData;

using CSharpDataFrame.Challenges.Vanilla;

using System.Globalization;
using CSharpDataFrame.Challenges.SixFieldTestData.SixTestDataTypes;
using CSharpDataFrame.SharedBetweenChallenges.CommonTypes;
using Parquet;
using Parquet.Schema;

public static class SixTestDataLoader
{
    /// <summary>Reads the single-file ("modern") Parquet source data into memory.</summary>
    public static DataPoint[] LoadSourceData(SixTestDataSetDescription dataDescription)
    {
        var path = SixTestDataSetDescription.SixDeriveSourceTestDataFilePath(dataDescription).SourceFilePathParquetSingleFile;
        var rows = new DataPoint[dataDescription.NumSourceRows];
        int next = 0;
        using var stream = File.OpenRead(path);
        using var reader = ParquetReader.CreateAsync(stream).GetAwaiter().GetResult();
        var fields = reader.Schema.GetDataFields().ToDictionary(f => f.Name);
        for (int g = 0; g < reader.RowGroupCount; g++)
        {
            using var groupReader = reader.OpenRowGroupReader(g);
            T[] Column<T>(string name) where T : struct
                => ToArray<T>(groupReader.ReadColumnAsync(fields[name]).GetAwaiter().GetResult().Data);
            var id = Column<int>("id");
            var grp = Column<int>("grp");
            var subgrp = Column<int>("subgrp");
            var a = Column<int>("A");
            var b = Column<int>("B");
            var c = Column<double>("C");
            var d = Column<double>("D");
            var e = Column<double>("E");
            var f = Column<double>("F");
            for (int i = 0; i < id.Length; i++)
            {
                rows[next++] = new DataPoint
                {
                    Id = id[i],
                    Grp = grp[i],
                    SubGrp = subgrp[i],
                    A = a[i],
                    B = b[i],
                    C = c[i],
                    D = d[i],
                    E = e[i],
                    F = f[i],
                };
            }
        }
        if (next != rows.Length)
        {
            throw new InvalidDataException($"{path} has {next} rows, expected {rows.Length}");
        }
        return rows;
    }

    // Parquet.Net returns T?[] for optional columns and T[] for required ones.
    private static T[] ToArray<T>(Array data) where T : struct => data switch
    {
        T[] plain => plain,
        T?[] nullable => nullable.Select(x => x!.Value).ToArray(),
        _ => throw new InvalidDataException($"Unexpected column type {data.GetType()}")
    };

    /// <summary>Reads the expected vanilla answer, ordered by (grp, subgrp).</summary>
    public static VanillaGroupResult[] LoadVanillaAnswer(SixTestDataSetDescription dataDescription)
    {
        var path = SixTestDataSetDescription.SixDeriveExpectedAnswerDataFilePathsCsv(dataDescription)[Challenge.VANILLA];
        var lines = File.ReadAllLines(path);
        var header = lines[0].Split(',');
        int Col(string name) => Array.IndexOf(header, name);
        double Value(string[] f, string name) => double.Parse(f[Col(name)], CultureInfo.InvariantCulture);
        return lines.Skip(1).Where(l => l.Length > 0).Select(l =>
        {
            var f = l.Split(',');
            return new VanillaGroupResult(
                int.Parse(f[Col("grp")], CultureInfo.InvariantCulture),
                int.Parse(f[Col("subgrp")], CultureInfo.InvariantCulture),
                Value(f, "mean_of_C"), Value(f, "max_of_D"), Value(f, "var_of_E"), Value(f, "var_of_E2"));
        })
        .OrderBy(r => r.Grp).ThenBy(r => r.SubGrp)
        .ToArray();
    }
}
