namespace CSharpDataFrame.Utilities;

using CSharpDataFrame.Challenges.SixFieldTestData.SixTestDataTypes;
using CSharpDataFrame.Challenges.Vanilla;

public static class StatisticsHelpers
{
    public static long GroupKey(int grp, int subGrp) => ((long)grp << 32) | (uint)subGrp;
    public static int GrpOf(long key) => (int)(key >> 32);
    public static int SubGrpOf(long key) => (int)(key & 0xFFFFFFFFL);

    public static double PopulationVarianceFromSums(double sumE, double sumE2, long count)
    {
        double mean = sumE / count;
        return sumE2 / count - mean * mean;
    }

    public static VanillaGroupResult ResultFromSums(long key, in SumsAccumulator a)
    {
        double v = PopulationVarianceFromSums(a.SumE, a.SumE2, a.Count);
        return new VanillaGroupResult(GrpOf(key), SubGrpOf(key), a.SumC / a.Count, a.MaxD, v, v);
    }
}

/// <summary>Running sums for single-pass mean/max/variance (E[E^2] - E[E]^2).</summary>
public struct SumsAccumulator
{
    public long Count;
    public double SumC;
    public double MaxD;
    public double SumE;
    public double SumE2;

    public void Add(DataPoint p)
    {
        if (Count == 0) { MaxD = double.NegativeInfinity; }
        Count++;
        SumC += p.C;
        if (p.D > MaxD) { MaxD = p.D; }
        double e = p.E;
        SumE += e;
        SumE2 += e * e;
    }

    public void Merge(in SumsAccumulator o)
    {
        if (o.Count == 0) { return; }
        if (Count == 0) { this = o; return; }
        Count += o.Count;
        SumC += o.SumC;
        if (o.MaxD > MaxD) { MaxD = o.MaxD; }
        SumE += o.SumE;
        SumE2 += o.SumE2;
    }
}

/// <summary>Welford running mean/M2 with Chan's parallel merge; numerically stable variance.</summary>
public struct WelfordAccumulator
{
    public long Count;
    public double SumC;
    public double MaxD;
    public double MeanE;
    public double M2E;

    public void Add(DataPoint p)
    {
        if (Count == 0) { MaxD = double.NegativeInfinity; }
        Count++;
        SumC += p.C;
        if (p.D > MaxD) { MaxD = p.D; }
        double delta = p.E - MeanE;
        MeanE += delta / Count;
        M2E += delta * (p.E - MeanE);
    }

    public void Merge(in WelfordAccumulator o)
    {
        if (o.Count == 0) { return; }
        if (Count == 0) { this = o; return; }
        long n = Count + o.Count;
        double delta = o.MeanE - MeanE;
        M2E += o.M2E + delta * delta * Count * o.Count / n;
        MeanE += delta * o.Count / n;
        Count = n;
        SumC += o.SumC;
        if (o.MaxD > MaxD) { MaxD = o.MaxD; }
    }

    public readonly VanillaGroupResult ToResult(long key)
    {
        double v = M2E / Count;
        return new VanillaGroupResult(
            StatisticsHelpers.GrpOf(key), StatisticsHelpers.SubGrpOf(key), SumC / Count, MaxD, v, v);
    }
}
