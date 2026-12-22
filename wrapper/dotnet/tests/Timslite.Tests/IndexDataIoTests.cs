using System;
using System.IO;
using System.Text;
using Timslite.Errors;

namespace Timslite.Tests;

public class IndexDataIoTests : IDisposable
{
    private readonly string _tempDir;
    private readonly Store _store;
    private readonly Dataset _dataset;

    public IndexDataIoTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "timslite_dotnet_index_data_io_" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_tempDir);
        _store = Store.Open(_tempDir);
        _store.CreateDataset("indexed", "io", new CreateDatasetOptions
        {
            Config = new DatasetConfig { IndexDataSize = 4 },
        });
        _dataset = _store.OpenDataset("indexed", "io");
    }

    public void Dispose()
    {
        _dataset.Dispose();
        _store.Dispose();
        try { Directory.Delete(_tempDir, true); } catch { }
    }

    [Fact]
    public void Patch_UpdatesOnlySubrange_AndLeavesBodyAndNeighborsUnchanged()
    {
        _dataset.WriteWithIndexData(100, Encoding.UTF8.GetBytes("body-100"), new byte[] { 1, 2, 3, 4 });
        _dataset.WriteWithIndexData(200, Encoding.UTF8.GetBytes("body-200"), new byte[] { 5, 6, 7, 8 });

        _dataset.WriteIndexData(100, 1, new byte[] { 9, 8 });

        var record = _dataset.ReadIndexData(100);
        Assert.NotNull(record);
        Assert.Equal(100, record!.Timestamp);
        Assert.Equal(new byte[] { 1, 9, 8, 4 }, record.IndexData);

        var latest = _dataset.ReadLatestIndexData();
        Assert.NotNull(latest);
        Assert.Equal(200, latest!.Timestamp);
        Assert.Equal(new byte[] { 5, 6, 7, 8 }, latest.IndexData);

        var neighbor = _dataset.ReadIndexData(200);
        Assert.NotNull(neighbor);
        Assert.Equal(new byte[] { 5, 6, 7, 8 }, neighbor!.IndexData);

        var body = _dataset.Read(100);
        Assert.NotNull(body);
        Assert.Equal(Encoding.UTF8.GetBytes("body-100"), body!.Data);

        var full = _dataset.ReadWithIndexData(100);
        Assert.NotNull(full);
        Assert.Equal(Encoding.UTF8.GetBytes("body-100"), full!.Data);
        Assert.Equal(new byte[] { 1, 9, 8, 4 }, full.IndexData);
    }

    [Fact]
    public void ReadIndexData_AndReadLatestIndexData_AbsenceReturnsNull()
    {
        Assert.Null(_dataset.ReadIndexData(50));
        Assert.Null(_dataset.ReadLatestIndexData());

        var ex = Assert.Throws<TmslException>(() =>
            _dataset.WriteIndexData(50, 0, new byte[] { 9 }));
        Assert.Equal(TmslErrorCode.NotFound, ex.Code);

        var emptyEx = Assert.Throws<TmslException>(() =>
            _dataset.WriteIndexData(50, 0, Array.Empty<byte>()));
        Assert.Equal(TmslErrorCode.NotFound, emptyEx.Code);
    }

    [Fact]
    public void ReadLatestIndexData_DoesNotFallBackAfterLatestDeleted()
    {
        _dataset.WriteWithIndexData(100, Encoding.UTF8.GetBytes("first"), new byte[] { 1, 2, 3, 4 });
        _dataset.WriteWithIndexData(200, Encoding.UTF8.GetBytes("second"), new byte[] { 5, 6, 7, 8 });
        _dataset.Delete(200);

        Assert.Null(_dataset.ReadLatestIndexData());
        Assert.Null(_dataset.ReadIndexData(200));

        var record = _dataset.ReadIndexData(100);
        Assert.NotNull(record);
        Assert.Equal(new byte[] { 1, 2, 3, 4 }, record!.IndexData);

        var ex = Assert.Throws<TmslException>(() =>
            _dataset.WriteIndexData(200, 0, new byte[] { 9 }));
        Assert.Equal(TmslErrorCode.NotFound, ex.Code);
    }

    [Fact]
    public void WriteIndexData_RejectsInvalidOffsetsWithoutMutation()
    {
        _dataset.WriteWithIndexData(100, Encoding.UTF8.GetBytes("body"), new byte[] { 1, 2, 3, 4 });

        foreach (var (offset, patch) in new (int, byte[])[]
        {
            (-1, Array.Empty<byte>()),
            (4, new byte[] { 1 }),
            (5, Array.Empty<byte>()),
            (3, new byte[] { 1, 2 }),
            (0, new byte[] { 1, 2, 3, 4, 5 }),
            (int.MaxValue, Array.Empty<byte>()),
        })
        {
            var ex = Assert.Throws<TmslException>(() => _dataset.WriteIndexData(100, offset, patch));
            Assert.Equal(TmslErrorCode.InvalidData, ex.Code);
        }

        var unchanged = _dataset.ReadIndexData(100);
        Assert.NotNull(unchanged);
        Assert.Equal(new byte[] { 1, 2, 3, 4 }, unchanged!.IndexData);
        Assert.Equal(Encoding.UTF8.GetBytes("body"), _dataset.Read(100)!.Data);

        // Offset equal to width is allowed only for an empty patch.
        _dataset.WriteIndexData(100, 4, Array.Empty<byte>());
        _dataset.WriteIndexData(100, 0, Array.Empty<byte>());
        Assert.Equal(new byte[] { 1, 2, 3, 4 }, _dataset.ReadIndexData(100)!.IndexData);
    }

    [Fact]
    public void ZeroWidthDataset_ReturnsPresentEmptyValue_AndEnforcesOffsetAndTarget()
    {
        var zeroDir = Path.Combine(_tempDir, "zero");
        using var store = Store.Open(zeroDir);
        store.CreateDataset("zero", "io", new CreateDatasetOptions
        {
            Config = new DatasetConfig { IndexDataSize = 0 },
        });
        using var dataset = store.OpenDataset("zero", "io");
        dataset.Write(7, Encoding.UTF8.GetBytes("zero-body"));

        var record = dataset.ReadIndexData(7);
        Assert.NotNull(record);
        Assert.Equal(7, record!.Timestamp);
        Assert.Empty(record.IndexData);

        var latest = dataset.ReadLatestIndexData();
        Assert.NotNull(latest);
        Assert.Equal(7, latest!.Timestamp);
        Assert.Empty(latest.IndexData);

        dataset.WriteIndexData(7, 0, Array.Empty<byte>());

        Assert.Null(dataset.ReadIndexData(8));

        var missingEx = Assert.Throws<TmslException>(() =>
            dataset.WriteIndexData(8, 0, Array.Empty<byte>()));
        Assert.Equal(TmslErrorCode.NotFound, missingEx.Code);

        var offsetEx = Assert.Throws<TmslException>(() =>
            dataset.WriteIndexData(7, 1, Array.Empty<byte>()));
        Assert.Equal(TmslErrorCode.InvalidData, offsetEx.Code);

        var patchEx = Assert.Throws<TmslException>(() =>
            dataset.WriteIndexData(7, 0, new byte[] { 9 }));
        Assert.Equal(TmslErrorCode.InvalidData, patchEx.Code);

        Assert.Equal(Encoding.UTF8.GetBytes("zero-body"), dataset.Read(7)!.Data);
    }
}
