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

    [Fact]
    public void FilteredPointReads_MatchMissAndKeepPointResultShapes()
    {
        WriteMaxRecords();
        using var maxFilter = _dataset.CompileIndexFilter(U64Filter(ulong.MaxValue));
        using var otherFilter = _dataset.CompileIndexFilter(U64Filter(7));

        var record = _dataset.ReadWithIndexFilter(100, maxFilter);
        Assert.NotNull(record);
        Assert.Equal(100, record!.Timestamp);
        Assert.Equal("a", Encoding.UTF8.GetString(record.Data));

        Assert.Null(_dataset.ReadWithIndexFilter(200, maxFilter));
        Assert.Null(_dataset.ReadWithIndexFilter(999, maxFilter));

        Assert.True(_dataset.ReadExistWithIndexFilter(300, maxFilter));
        Assert.False(_dataset.ReadExistWithIndexFilter(200, maxFilter));
        Assert.False(_dataset.ReadExistWithIndexFilter(999, maxFilter));

        Assert.Equal((uint?)1, _dataset.ReadLengthWithIndexFilter(100, maxFilter));
        Assert.Null(_dataset.ReadLengthWithIndexFilter(200, maxFilter));
        Assert.Null(_dataset.ReadLengthWithIndexFilter(999, maxFilter));

        Assert.Equal(300, _dataset.ReadLatestWithIndexFilter(maxFilter)!.Timestamp);
        Assert.Null(_dataset.ReadLatestWithIndexFilter(otherFilter));
    }

    [Fact]
    public void FilteredPointReads_EmptyRecordIsVisibleWithZeroLength()
    {
        WriteMaxRecords();
        _dataset.WriteWithIndexData(400, Array.Empty<byte>(), U64(ulong.MaxValue));
        using var filter = _dataset.CompileIndexFilter(U64Filter(ulong.MaxValue));

        Assert.True(_dataset.ReadExistWithIndexFilter(400, filter));
        Assert.Equal((uint?)0, _dataset.ReadLengthWithIndexFilter(400, filter));
        Assert.Empty(_dataset.ReadWithIndexFilter(400, filter)!.Data);
    }

    [Fact]
    public void FilteredPointReads_WrongWidthIsAnErrorEvenWhenAbsent()
    {
        WriteMaxRecords();
        using var filter = _dataset.CompileIndexFilter(U64Filter(ulong.MaxValue));

        _store.CreateDataset(
            "narrow",
            "filter",
            new CreateDatasetOptions { Config = new DatasetConfig { IndexDataSize = 4 } }
        );
        using var narrow = _store.OpenDataset("narrow", "filter");

        Assert.Equal(
            TmslErrorCode.InvalidData,
            Assert.Throws<TmslException>(() => narrow.ReadWithIndexFilter(0, filter)).Code
        );
        Assert.Equal(
            TmslErrorCode.InvalidData,
            Assert.Throws<TmslException>(() => narrow.ReadLatestWithIndexFilter(filter)).Code
        );
        Assert.Equal(
            TmslErrorCode.InvalidData,
            Assert.Throws<TmslException>(() => narrow.ReadExistWithIndexFilter(0, filter)).Code
        );
        Assert.Equal(
            TmslErrorCode.InvalidData,
            Assert.Throws<TmslException>(() => narrow.ReadLengthWithIndexFilter(0, filter)).Code
        );
    }

    [Fact]
    public void Counts_AreInclusiveZeroForReversedRangesAndUlong()
    {
        WriteMaxRecords();
        using var filter = _dataset.CompileIndexFilter(U64Filter(ulong.MaxValue));

        ulong total = _dataset.Count(100, 300);
        ulong filtered = _dataset.CountWithIndexFilter(100, 300, filter);

        Assert.Equal(3UL, total);
        Assert.Equal(2UL, filtered);
        Assert.Equal(1UL, _dataset.Count(200, 200));
        Assert.Equal(0UL, _dataset.CountWithIndexFilter(200, 200, filter));
        Assert.Equal(1UL, _dataset.CountWithIndexFilter(300, 300, filter));
        Assert.Equal(0UL, _dataset.Count(101, 199));
        Assert.Equal(0UL, _dataset.CountWithIndexFilter(101, 199, filter));
        Assert.Equal(0UL, _dataset.Count(300, 100));
        Assert.Equal(0UL, _dataset.CountWithIndexFilter(300, 100, filter));
    }

    [Fact]
    public void Counts_EmptyDatasetAndNegativeTimestampsAreExact()
    {
        using var filter = _dataset.CompileIndexFilter(U64Filter(ulong.MaxValue));

        Assert.Equal(0UL, _dataset.Count(5, 5));
        Assert.Equal(0UL, _dataset.CountWithIndexFilter(5, 5, filter));

        _dataset.WriteWithIndexData(-1, Encoding.UTF8.GetBytes("neg"), U64(ulong.MaxValue));
        _dataset.WriteWithIndexData(99, Encoding.UTF8.GetBytes("hit"), U64(ulong.MaxValue));

        Assert.Equal(2UL, _dataset.Count(-1, 99));
        Assert.Equal(1UL, _dataset.Count(-1, -1));
        Assert.Equal(2UL, _dataset.CountWithIndexFilter(-1, 99, filter));
        Assert.Equal(1UL, _dataset.CountWithIndexFilter(-1, -1, filter));
        Assert.Equal(-1, _dataset.ReadWithIndexFilter(-1, filter)!.Timestamp);
    }

    [Fact]
    public void PeriodCounts_HandleNegativeTimestampsGapsInclusiveEndAndFilters()
    {
        for (byte continuous = 0; continuous <= 1; continuous++)
        {
            string name = $"period_{continuous}";
            _store.CreateDataset(
                name,
                "filter",
                new CreateDatasetOptions
                {
                    Config = new DatasetConfig
                    {
                        IndexDataSize = 8,
                        IndexContinuous = continuous,
                    },
                }
            );
            using var ds = _store.OpenDataset(name, "filter");
            ds.WriteWithIndexData(-1, Encoding.UTF8.GetBytes("neg"), U64(1));
            ds.WriteWithIndexData(0, Encoding.UTF8.GetBytes("zero"), U64(0));
            ds.WriteWithIndexData(20, Encoding.UTF8.GetBytes("twenty"), U64(1));

            var rows = ds.CountByPeriod(-1, 20, 10);
            Assert.Equal(new (long, ulong)[] { (-10, 1), (0, 1), (20, 1) }, PeriodPairs(rows));
            Assert.Equal(new (long, ulong)[] { (20, 1) }, PeriodPairs(ds.CountByPeriod(20, 20, 10)));
            Assert.Empty(ds.CountByPeriod(1, 19, 10)); // gap omitted
            Assert.Empty(ds.CountByPeriod(20, -1, 10)); // reversed range
            Assert.Empty(ds.CountByPeriod(21, 100, 10)); // no records

            using var filter = ds.CompileIndexFilter(
                FieldBitsFilter("<Q0", "$bitsAnySet", new object[] { 0 })
            );
            Assert.Equal(
                new (long, ulong)[] { (-10, 1), (20, 1) },
                PeriodPairs(ds.CountByPeriodWithIndexFilter(-1, 20, 10, filter))
            );
            Assert.Empty(ds.CountByPeriodWithIndexFilter(1, 19, 10, filter));
            Assert.Empty(ds.CountByPeriodWithIndexFilter(20, -1, 10, filter));
        }
    }

    [Fact]
    public void PeriodCounts_RejectInvalidPeriodEvenForReversedAndEmptyRanges()
    {
        using var filter = _dataset.CompileIndexFilter(U64Filter(1));
        foreach (long period in new[] { 0L, -1L, long.MinValue })
        {
            Assert.Equal(
                TmslErrorCode.InvalidData,
                Assert.Throws<TmslException>(() => _dataset.CountByPeriod(20, -1, period)).Code
            );
            Assert.Equal(
                TmslErrorCode.InvalidData,
                Assert.Throws<TmslException>(() => _dataset.CountByPeriod(0, 0, period)).Code
            );
            Assert.Equal(
                TmslErrorCode.InvalidData,
                Assert.Throws<TmslException>(() =>
                    _dataset.CountByPeriodWithIndexFilter(20, -1, period, filter)
                ).Code
            );
            Assert.Equal(
                TmslErrorCode.InvalidData,
                Assert.Throws<TmslException>(() =>
                    _dataset.CountByPeriodWithIndexFilter(0, 0, period, filter)
                ).Code
            );
        }
    }

    [Fact]
    public void PeriodCounts_FilterWidthMismatchErrorsForReversedAndEmptyRanges()
    {
        using var filter = _dataset.CompileIndexFilter(
            FieldBitsFilter("<Q0", "$bitsAllSet", 1UL << 63)
        );
        _store.CreateDataset(
            "narrow",
            "filter",
            new CreateDatasetOptions { Config = new DatasetConfig { IndexDataSize = 4 } }
        );
        using var narrow = _store.OpenDataset("narrow", "filter");

        Assert.Equal(
            TmslErrorCode.InvalidData,
            Assert.Throws<TmslException>(() =>
                narrow.CountByPeriodWithIndexFilter(1, 1, 10, filter)
            ).Code
        );
        Assert.Equal(
            TmslErrorCode.InvalidData,
            Assert.Throws<TmslException>(() =>
                narrow.CountByPeriodWithIndexFilter(20, -1, 10, filter)
            ).Code
        );
    }

    [Fact]
    public void PeriodCounts_NullDisposedFilterAndClosedDatasetFollowCountConventions()
    {
        Assert.Throws<ArgumentNullException>(() =>
            _dataset.CountByPeriodWithIndexFilter(0, 0, 10, null!)
        );

        var filter = _dataset.CompileIndexFilter(U64Filter(1));
        filter.Dispose();
        Assert.Throws<ObjectDisposedException>(() =>
            _dataset.CountByPeriodWithIndexFilter(0, 0, 10, filter)
        );

        using var liveFilter = _dataset.CompileIndexFilter(U64Filter(1));
        _store.CreateDataset(
            "period_closed",
            "filter",
            new CreateDatasetOptions { Config = new DatasetConfig { IndexDataSize = 8 } }
        );
        var closed = _store.OpenDataset("period_closed", "filter");
        closed.Dispose();
        Assert.Throws<ObjectDisposedException>(() => closed.CountByPeriod(0, 0, 10));
        Assert.Throws<ObjectDisposedException>(() =>
            closed.CountByPeriodWithIndexFilter(0, 0, 10, liveFilter)
        );
    }

    [Fact]
    public void BitwiseFilters_AllFourOperatorsViaDocumentsMatchCoreSemantics()
    {
        _store.CreateDataset(
            "flags",
            "filter",
            new CreateDatasetOptions { Config = new DatasetConfig { IndexDataSize = 1 } }
        );
        using var flags = _store.OpenDataset("flags", "filter");
        foreach (var (ts, value) in new (long, byte)[] { (10, 0), (11, 1), (12, 9) })
        {
            flags.WriteWithIndexData(ts, Encoding.UTF8.GetBytes("x"), new[] { value });
        }

        var expected = new (string Operator, long[] Timestamps)[]
        {
            ("$bitsAllClear", new long[] { 10 }),
            ("$bitsAllSet", new long[] { 12 }),
            ("$bitsAnyClear", new long[] { 10, 11 }),
            ("$bitsAnySet", new long[] { 11, 12 }),
        };
        foreach (var (opName, timestamps) in expected)
        {
            foreach (object operand in new object[] { 9, new object[] { 0, 3, 0 } })
            {
                using var filter = flags.CompileIndexFilter(
                    FieldBitsFilter("B0", opName, operand)
                );
                var periodRows = new (long, ulong)[timestamps.Length];
                for (int i = 0; i < timestamps.Length; i++)
                {
                    periodRows[i] = (timestamps[i], 1);
                }
                Assert.Equal(
                    (ulong)timestamps.Length,
                    flags.CountWithIndexFilter(10, 12, filter)
                );
                Assert.Equal(
                    periodRows,
                    PeriodPairs(flags.CountByPeriodWithIndexFilter(10, 12, 1, filter))
                );
                Assert.Equal(
                    timestamps,
                    Timestamps(flags.QueryWithIndexFilter(10, 12, filter))
                );
            }
        }
    }

    [Fact]
    public void BitwiseFilters_PreserveHighU64BitAndRejectInvalidDocuments()
    {
        ulong high = 1UL << 63;
        _dataset.WriteWithIndexData(-1, Encoding.UTF8.GetBytes("a"), U64(high));
        _dataset.WriteWithIndexData(0, Encoding.UTF8.GetBytes("b"), U64(1));
        _dataset.WriteWithIndexData(20, Encoding.UTF8.GetBytes("c"), U64(high | 1));

        Assert.Equal(
            new (long, ulong)[] { (-10, 1), (0, 1), (20, 1) },
            PeriodPairs(_dataset.CountByPeriod(-1, 20, 10))
        );

        foreach (object operand in new object[] { high, new object[] { 63 } })
        {
            using var allSet = _dataset.CompileIndexFilter(
                FieldBitsFilter("<Q0", "$bitsAllSet", operand)
            );
            using var anySet = _dataset.CompileIndexFilter(
                FieldBitsFilter("<Q0", "$bitsAnySet", operand)
            );
            using var allClear = _dataset.CompileIndexFilter(
                FieldBitsFilter("<Q0", "$bitsAllClear", operand)
            );
            using var anyClear = _dataset.CompileIndexFilter(
                FieldBitsFilter("<Q0", "$bitsAnyClear", operand)
            );

            foreach (var filter in new[] { allSet, anySet })
            {
                Assert.Equal(2UL, _dataset.CountWithIndexFilter(-1, 20, filter));
                Assert.Equal(
                    new (long, ulong)[] { (-10, 1), (20, 1) },
                    PeriodPairs(_dataset.CountByPeriodWithIndexFilter(-1, 20, 10, filter))
                );
                Assert.Equal(new long[] { -1, 20 }, Timestamps(_dataset.QueryWithIndexFilter(-1, 20, filter)));
            }
            foreach (var filter in new[] { allClear, anyClear })
            {
                Assert.Equal(1UL, _dataset.CountWithIndexFilter(-1, 20, filter));
                Assert.Equal(
                    new (long, ulong)[] { (0, 1) },
                    PeriodPairs(_dataset.CountByPeriodWithIndexFilter(-1, 20, 10, filter))
                );
                Assert.Equal(new long[] { 0 }, Timestamps(_dataset.QueryWithIndexFilter(-1, 20, filter)));
            }
        }

        using var empty = _dataset.CompileIndexFilter(
            FieldBitsFilter("<Q0", "$bitsAllSet", 1UL << 62)
        );
        Assert.Empty(_dataset.QueryWithIndexFilter(-1, 20, empty));
        Assert.Equal(0UL, _dataset.CountWithIndexFilter(-1, 20, empty));
        Assert.Empty(_dataset.CountByPeriodWithIndexFilter(-1, 20, 10, empty));

        Assert.Equal(
            TmslErrorCode.InvalidData,
            Assert.Throws<TmslException>(() =>
                _dataset.CompileIndexFilter(FieldBitsFilter("B0", "$bitsAnySet", -1L))
            ).Code
        );
        Assert.Equal(
            TmslErrorCode.InvalidData,
            Assert.Throws<TmslException>(() =>
                _dataset.CompileIndexFilter(FieldBitsFilter("B0", "$bitsAllSet", 256))
            ).Code
        );
        Assert.Equal(
            TmslErrorCode.InvalidData,
            Assert.Throws<TmslException>(() =>
                _dataset.CompileIndexFilter(FieldBitsFilter("<q0", "$bitsAllSet", 1))
            ).Code
        );
        Assert.Equal(
            TmslErrorCode.InvalidData,
            Assert.Throws<TmslException>(() =>
                _dataset.CompileIndexFilter(FieldBitsFilter("B0", "$bitsAllSet", 1.0))
            ).Code
        );
    }

    private static Dictionary<string, object?> FieldBitsFilter(
        string field,
        string opName,
        object operand
    )
    {
        return new Dictionary<string, object?>
        {
            [field] = new Dictionary<string, object?> { [opName] = operand },
        };
    }

    private static (long PeriodStart, ulong Count)[] PeriodPairs(IReadOnlyList<PeriodCount> rows)
    {
        var pairs = new (long, ulong)[rows.Count];
        for (int i = 0; i < rows.Count; i++)
        {
            pairs[i] = (rows[i].PeriodStart, rows[i].Count);
        }
        return pairs;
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