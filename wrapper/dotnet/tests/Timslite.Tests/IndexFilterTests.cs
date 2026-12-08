using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Numerics;
using System.Text;
using Timslite.Errors;

namespace Timslite.Tests;

public class IndexFilterTests : IDisposable
{
    private readonly string _tempDir;
    private readonly Store _store;
    private readonly Dataset _dataset;

    public IndexFilterTests()
    {
        _tempDir = Path.Combine(
            Path.GetTempPath(),
            "timslite_dotnet_index_filter_" + Guid.NewGuid().ToString("N")
        );
        Directory.CreateDirectory(_tempDir);
        _store = Store.Open(_tempDir);
        _store.CreateDataset(
            "indexed",
            "filter",
            new CreateDatasetOptions { Config = new DatasetConfig { IndexDataSize = 8 } }
        );
        _dataset = _store.OpenDataset("indexed", "filter");
    }

    public void Dispose()
    {
        _dataset.Dispose();
        _store.Dispose();
        try
        {
            Directory.Delete(_tempDir, true);
        }
        catch { }
    }

    private static byte[] U64(ulong value)
    {
        var bytes = new byte[8];
        BinaryPrimitives.WriteUInt64LittleEndian(bytes, value);
        return bytes;
    }

    private static byte[] F64(double value)
    {
        var bytes = new byte[8];
        BinaryPrimitives.WriteDoubleLittleEndian(bytes, value);
        return bytes;
    }

    private static Dictionary<string, object?> U64Filter(ulong value)
    {
        return new Dictionary<string, object?> { ["<Q0"] = value };
    }

    private void WriteMaxRecords()
    {
        _dataset.WriteWithIndexData(100, Encoding.UTF8.GetBytes("a"), U64(ulong.MaxValue));
        _dataset.WriteWithIndexData(200, Encoding.UTF8.GetBytes("bb"), U64(7));
        _dataset.WriteWithIndexData(300, Encoding.UTF8.GetBytes("ccc"), U64(ulong.MaxValue));
    }

    [Fact]
    public void QueryWithIndexFilter_MatchesU64Max_AndReusesCompiledFilter()
    {
        WriteMaxRecords();
        using var filter = _dataset.CompileIndexFilter(U64Filter(ulong.MaxValue));

        var first = _dataset.QueryWithIndexFilter(100, 300, filter);
        Assert.Equal(new long[] { 100, 300 }, Timestamps(first));
        Assert.Equal("a", Encoding.UTF8.GetString(first[0].Data));

        // The same compiled filter is reusable.
        var second = _dataset.QueryWithIndexFilter(100, 300, filter);
        Assert.Equal(new long[] { 100, 300 }, Timestamps(second));
    }

    [Fact]
    public void QueryExistWithIndexFilter_ReturnsBitmapForMatches()
    {
        WriteMaxRecords();
        using var filter = _dataset.CompileIndexFilter(U64Filter(ulong.MaxValue));

        var bitmap = _dataset.QueryExistWithIndexFilter(100, 300, filter);
        Assert.Equal(26, bitmap.Length); // ceil((300 - 100 + 1) / 8)
        Assert.Equal(1, bitmap[0] & 0b1);
        Assert.Equal(1, bitmap[25] & 0b1);
        Assert.Equal(2, CountSetBits(bitmap));
    }

    [Fact]
    public void QueryLengthWithIndexFilter_ReturnsMatchingLengths()
    {
        WriteMaxRecords();
        using var filter = _dataset.CompileIndexFilter(U64Filter(ulong.MaxValue));

        var lengths = _dataset.QueryLengthWithIndexFilter(100, 300, filter);
        Assert.Equal(2, lengths.Count);
        Assert.Equal(100, lengths[0].Timestamp);
        Assert.Equal(1u, lengths[0].Length);
        Assert.Equal(300, lengths[1].Timestamp);
        Assert.Equal(3u, lengths[1].Length);
    }

    [Fact]
    public void Iterators_SkipAndOutliveCompiledFilter()
    {
        WriteMaxRecords();
        var filter = _dataset.CompileIndexFilter(U64Filter(ulong.MaxValue));
        using var iter = _dataset.QueryIterWithIndexFilter(100, 300, filter);
        filter.Dispose(); // iterator keeps its own compiled copy

        Assert.True(iter.MoveNext());
        Assert.Equal(100, iter.Current.Timestamp);
        Assert.True(iter.MoveNext());
        Assert.Equal(300, iter.Current.Timestamp);
        Assert.False(iter.MoveNext());

        using var skippedFilter = _dataset.CompileIndexFilter(U64Filter(ulong.MaxValue));
        using var skipped = _dataset.QueryIterWithIndexFilter(100, 300, skippedFilter);
        skipped.Skip(1);
        Assert.True(skipped.MoveNext());
        Assert.Equal(300, skipped.Current.Timestamp);

        using var lengthFilter = _dataset.CompileIndexFilter(U64Filter(ulong.MaxValue));
        using var lengthIter = _dataset.QueryLengthIterWithIndexFilter(100, 300, lengthFilter);
        var lengths = lengthIter.CollectAll();
        Assert.Equal(2, lengths.Count);
        Assert.Equal(300, lengths[1].Timestamp);
    }

    [Fact]
    public void QueryWithIndexFilter_CrossWidthReuse_Rejected()
    {
        WriteMaxRecords();
        using var filter = _dataset.CompileIndexFilter(U64Filter(ulong.MaxValue));

        _store.CreateDataset(
            "narrow",
            "filter",
            new CreateDatasetOptions { Config = new DatasetConfig { IndexDataSize = 4 } }
        );
        using var narrow = _store.OpenDataset("narrow", "filter");
        narrow.WriteWithIndexData(100, Encoding.UTF8.GetBytes("a"), new byte[] { 1, 2, 3, 4 });

        var ex = Assert.Throws<TmslException>(() =>
            narrow.QueryWithIndexFilter(0, 200, filter)
        );
        Assert.Equal(TmslErrorCode.InvalidData, ex.Code);
    }

    [Fact]
    public void CompileIndexFilter_RejectsSemanticOperandErrors()
    {
        // Negative constant for an unsigned 8-byte field is rejected by the core compiler.
        var ex = Assert.Throws<TmslException>(() =>
            _dataset.CompileIndexFilter(new Dictionary<string, object?> { ["<Q0"] = -1L })
        );
        Assert.Equal(TmslErrorCode.InvalidData, ex.Code);
    }

    [Fact]
    public void CompileIndexFilter_FloatValuesKeepFloatingTokenShape()
    {
        _dataset.WriteWithIndexData(100, Encoding.UTF8.GetBytes("f"), F64(5.0));

        using var filter = _dataset.CompileIndexFilter(
            new Dictionary<string, object?> { ["<d0"] = 5.0 }
        );
        var results = _dataset.QueryWithIndexFilter(0, 200, filter);
        Assert.Single(results);
        Assert.Equal(100, results[0].Timestamp);

        string json = IndexFilterJsonWriter.Serialize(
            new Dictionary<string, object?>
            {
                ["<d0"] = 5.0,
                ["<Q0"] = ulong.MaxValue,
            }
        );
        Assert.Contains("\"<d0\":5.0", json);
        Assert.Contains("\"<Q0\":18446744073709551615", json);
    }

    [Fact]
    public void CompileIndexFilter_RejectsInvalidValues()
    {
        Assert.Throws<ArgumentException>(() =>
            _dataset.CompileIndexFilter(
                new Dictionary<string, object?> { ["<Q0"] = "not-a-number" }
            )
        );
        Assert.Throws<ArgumentException>(() =>
            _dataset.CompileIndexFilter(new Dictionary<string, object?> { ["<d0"] = double.NaN })
        );
        Assert.Throws<ArgumentException>(() =>
            _dataset.CompileIndexFilter(
                new Dictionary<string, object?>
                {
                    ["<Q0"] = BigInteger.Parse("18446744073709551616"),
                }
            )
        );
    }

    [Fact]
    public void CompileIndexFilter_RejectsCyclesAndExcessiveDepth()
    {
        var cyclic = new Dictionary<string, object?>();
        cyclic["$not"] = cyclic;
        var cycle = Assert.Throws<ArgumentException>(() => _dataset.CompileIndexFilter(cyclic));
        Assert.Contains("cycle", cycle.Message);

        var deep = new Dictionary<string, object?>();
        var current = deep;
        for (int i = 0; i < IndexFilterJsonWriter.MaxDepth + 1; i++)
        {
            var child = new Dictionary<string, object?>();
            current["$not"] = child;
            current = child;
        }
        Assert.Throws<ArgumentException>(() => _dataset.CompileIndexFilter(deep));
    }

    [Fact]
    public void CompiledIndexFilter_DisposedAccessThrows()
    {
        using var filter = _dataset.CompileIndexFilter(U64Filter(ulong.MaxValue));
        filter.Dispose();
        Assert.Throws<ObjectDisposedException>(() =>
            _dataset.QueryWithIndexFilter(0, 100, filter)
        );
    }

    private static long[] Timestamps(IReadOnlyList<Record> records)
    {
        var timestamps = new long[records.Count];
        for (int i = 0; i < records.Count; i++)
        {
            timestamps[i] = records[i].Timestamp;
        }
        return timestamps;
    }

    private static int CountSetBits(byte[] bytes)
    {
        int count = 0;
        foreach (byte value in bytes)
        {
            count += System.Numerics.BitOperations.PopCount((uint)value);
        }
        return count;
    }
}