using System;
using System.IO;
using System.Text;
using Timslite.Errors;

namespace Timslite.Tests;

public class IndexDataTests : IDisposable
{
    private readonly string _tempDir;
    private readonly Store _store;
    private readonly Dataset _dataset;

    public IndexDataTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "timslite_dotnet_index_data_" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_tempDir);
        _store = Store.Open(_tempDir);
        _store.CreateDataset("indexed", "test", new CreateDatasetOptions
        {
            Config = new DatasetConfig { IndexDataSize = 3 },
        });
        _dataset = _store.OpenDataset("indexed", "test");
    }

    public void Dispose()
    {
        _dataset.Dispose();
        _store.Dispose();
        try { Directory.Delete(_tempDir, true); } catch { }
    }

    [Fact]
    public void WriteAndAppend_RoundtripsDataAndIndexData()
    {
        _dataset.WriteWithIndexData(100, Encoding.UTF8.GetBytes("a"), new byte[] { 1, 2, 3 });
        _dataset.AppendWithIndexData(100, Encoding.UTF8.GetBytes("b"), new byte[] { 4, 5, 6 });

        var record = _dataset.ReadWithIndexData(100);
        Assert.NotNull(record);
        Assert.Equal(100, record!.Timestamp);
        Assert.Equal(Encoding.UTF8.GetBytes("ab"), record.Data);
        Assert.Equal(new byte[] { 4, 5, 6 }, record.IndexData);
    }

    [Fact]
    public void ReadWithIndexData_Missing_ReturnsNull()
    {
        Assert.Null(_dataset.ReadWithIndexData(9999));
    }

    [Fact]
    public void ReadLatestWithIndexData_ReturnsLatestRecord()
    {
        _dataset.WriteWithIndexData(100, Encoding.UTF8.GetBytes("first"), new byte[] { 1, 2, 3 });
        _dataset.WriteWithIndexData(200, Encoding.UTF8.GetBytes("second"), new byte[] { 4, 5, 6 });

        var record = _dataset.ReadLatestWithIndexData();
        Assert.NotNull(record);
        Assert.Equal(200, record!.Timestamp);
        Assert.Equal(Encoding.UTF8.GetBytes("second"), record.Data);
        Assert.Equal(new byte[] { 4, 5, 6 }, record.IndexData);
    }

    [Fact]
    public void ReadLatestWithIndexData_Empty_ReturnsNull()
    {
        Assert.Null(_dataset.ReadLatestWithIndexData());
    }

    [Fact]
    public void WriteNowWithIndexData_Roundtrips()
    {
        _dataset.WriteNowWithIndexData(Encoding.UTF8.GetBytes("now"), new byte[] { 7, 8, 9 });

        var record = _dataset.ReadLatestWithIndexData();
        Assert.NotNull(record);
        Assert.Equal(Encoding.UTF8.GetBytes("now"), record!.Data);
        Assert.Equal(new byte[] { 7, 8, 9 }, record.IndexData);
    }

    [Fact]
    public void AppendNowWithIndexData_Roundtrips()
    {
        _dataset.AppendNowWithIndexData(Encoding.UTF8.GetBytes("now"), new byte[] { 7, 8, 9 });

        var record = _dataset.ReadLatestWithIndexData();
        Assert.NotNull(record);
        Assert.Equal(Encoding.UTF8.GetBytes("now"), record!.Data);
        Assert.Equal(new byte[] { 7, 8, 9 }, record.IndexData);
    }

    [Fact]
    public void WriteWithIndexData_WrongLength_ThrowsWithoutMutation()
    {
        _dataset.WriteWithIndexData(100, Encoding.UTF8.GetBytes("body"), new byte[] { 1, 2, 3 });

        var ex = Assert.Throws<TmslException>(() =>
            _dataset.WriteWithIndexData(100, Encoding.UTF8.GetBytes("replaced"), new byte[] { 1, 2 }));
        Assert.Equal(TmslErrorCode.InvalidData, ex.Code);

        var record = _dataset.ReadWithIndexData(100);
        Assert.NotNull(record);
        Assert.Equal(Encoding.UTF8.GetBytes("body"), record!.Data);
        Assert.Equal(new byte[] { 1, 2, 3 }, record.IndexData);

        var ex2 = Assert.Throws<TmslException>(() =>
            _dataset.WriteWithIndexData(200, Encoding.UTF8.GetBytes("new"), Array.Empty<byte>()));
        Assert.Equal(TmslErrorCode.InvalidData, ex2.Code);
        Assert.Null(_dataset.Read(200));
    }

    [Fact]
    public void AppendWithIndexData_EmptyWithWrongLength_ThrowsWithoutMutation()
    {
        _dataset.WriteWithIndexData(100, Encoding.UTF8.GetBytes("body"), new byte[] { 1, 2, 3 });

        var ex = Assert.Throws<TmslException>(() =>
            _dataset.AppendWithIndexData(100, Array.Empty<byte>(), new byte[] { 1, 2 }));
        Assert.Equal(TmslErrorCode.InvalidData, ex.Code);

        var record = _dataset.ReadWithIndexData(100);
        Assert.NotNull(record);
        Assert.Equal(Encoding.UTF8.GetBytes("body"), record!.Data);
        Assert.Equal(new byte[] { 1, 2, 3 }, record.IndexData);
    }
}