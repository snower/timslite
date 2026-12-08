using System;
using System.IO;
using System.Text;
using Timslite.Errors;

namespace Timslite.Tests;

public class ConfigTests : IDisposable
{
    private readonly string _tempDir;

    public ConfigTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"timslite_dotnet_config_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        try { Directory.Delete(_tempDir, recursive: true); } catch { }
    }

    [Fact]
    public void StoreConfig_Defaults_OpenSucceeds()
    {
        using var store = Store.Open(_tempDir, new StoreConfig());
        Assert.False(store.IsClosed);
    }

    [Fact]
    public void StoreConfig_CustomValues_OpenSucceeds()
    {
        var config = new StoreConfig
        {
            FlushIntervalSeconds = 60,
            IdleTimeoutSeconds = 30,
            DataSegmentSize = 8 * 1024 * 1024,
            IndexSegmentSize = 4 * 1024 * 1024,
            CompressLevel = 6,
            CacheMaxMemory = 16 * 1024 * 1024,
            CacheIdleTimeoutSeconds = 120,
            RetentionCheckHour = 0,
            EnableBackgroundThread = false,
            EnableJournal = true,
            ReadOnly = false,
        };
        using var store = Store.Open(_tempDir, config);
        Assert.False(store.IsClosed);
    }

    [Fact]
    public void StoreConfig_ReadOnly_CanOpen()
    {
        using (var store = Store.Open(_tempDir))
        {
            store.CreateDataset("ro", "test");
            using var ds = store.OpenDataset("ro", "test");
            ds.Write(100, new byte[] { 1, 2, 3 });
            ds.Flush();
        }

        var roConfig = new StoreConfig { ReadOnly = true };
        using var roStore = Store.Open(_tempDir, roConfig);
        Assert.True(roStore.IsReadOnly());
    }

    [Fact]
    public void DatasetConfig_Custom_CreateSucceeds()
    {
        var dsConfig = new DatasetConfig
        {
            DataSegmentSize = 2 * 1024 * 1024,
            IndexSegmentSize = 1024 * 1024,
            CompressLevel = 3,
            RetentionWindow = 0,
            EnableJournal = false,
        };
        var options = new CreateDatasetOptions { Config = dsConfig };

        using var store = Store.Open(_tempDir);
        store.CreateDataset("custom", "ds", options);
        using var ds = store.OpenDataset("custom", "ds");
        Assert.False(ds.IsClosed);
    }

    [Fact]
    public void DatasetConfig_TimestampUnitsPerSeconds_RoundTripsThroughInspect()
    {
        var dsConfig = new DatasetConfig
        {
            DataSegmentSize = 2 * 1024 * 1024,
            IndexSegmentSize = 1024 * 1024,
            RetentionWindow = 3_600_000_000,
            TimestampUnitsPerSeconds = 1_000_000,
        };
        using var store = Store.Open(_tempDir);
        store.CreateDataset("scale", "ds", new CreateDatasetOptions { Config = dsConfig });

        var result = store.InspectDataset("scale", "ds");
        Assert.Equal(1_000_000UL, result.Info.TimestampUnitsPerSeconds);
        Assert.Equal(3_600_000_000UL, result.Info.RetentionWindow);
    }

    [Fact]
    public void DatasetConfig_TimestampUnitsPerSeconds_DefaultsToZero()
    {
        using var store = Store.Open(_tempDir);
        store.CreateDataset("legacy", "ds", new CreateDatasetOptions());

        var result = store.InspectDataset("legacy", "ds");
        Assert.Equal(0UL, result.Info.TimestampUnitsPerSeconds);
    }

    [Fact]
    public void DatasetConfig_IndexDataSize_DefaultsToZero()
    {
        using var store = Store.Open(_tempDir);
        store.CreateDataset("compact-default", "ds", new CreateDatasetOptions());

        var result = store.InspectDataset("compact-default", "ds");
        Assert.Equal(0U, result.Info.IndexDataSize);
    }

    [Fact]
    public void DatasetConfig_IndexDataSize_RoundTripsThreeAndSixteen()
    {
        using var store = Store.Open(_tempDir);
        store.CreateDataset("compact-three", "ds", new CreateDatasetOptions
        {
            Config = new DatasetConfig { IndexDataSize = 3 },
        });
        store.CreateDataset("compact-sixteen", "ds", new CreateDatasetOptions
        {
            Config = new DatasetConfig { IndexDataSize = 16 },
        });

        Assert.Equal(3U, store.InspectDataset("compact-three", "ds").Info.IndexDataSize);
        Assert.Equal(16U, store.InspectDataset("compact-sixteen", "ds").Info.IndexDataSize);
    }

    [Fact]
    public void DatasetConfig_IndexReservedSize_DefaultAllowsSparseBackfillWithOrderedQueries()
    {
        using var store = Store.Open(_tempDir);
        store.CreateDataset("sparse-default", "ds");
        using var ds = store.OpenDataset("sparse-default", "ds");

        ds.Write(100, Encoding.UTF8.GetBytes("a"));
        ds.Write(150, Encoding.UTF8.GetBytes("ccc"));
        ds.Write(120, Encoding.UTF8.GetBytes("bb"));

        var record = ds.Read(120);
        Assert.NotNull(record);
        Assert.Equal(new byte[] { (byte)'b', (byte)'b' }, record!.Data);

        var records = ds.Query(1, 200);
        Assert.Equal(3, records.Count);
        Assert.Equal(100, records[0].Timestamp);
        Assert.Equal(120, records[1].Timestamp);
        Assert.Equal(150, records[2].Timestamp);

        var lengths = ds.QueryLength(1, 200);
        Assert.Equal(3, lengths.Count);
        Assert.Equal(100, lengths[0].Timestamp);
        Assert.Equal(1U, lengths[0].Length);
        Assert.Equal(120, lengths[1].Timestamp);
        Assert.Equal(2U, lengths[1].Length);
        Assert.Equal(150, lengths[2].Timestamp);
        Assert.Equal(3U, lengths[2].Length);
    }

    [Fact]
    public void DatasetConfig_IndexReservedSize_ExplicitZeroStillAllowsSparseBackfill()
    {
        using var store = Store.Open(_tempDir);
        store.CreateDataset("sparse-zero", "ds", new CreateDatasetOptions
        {
            Config = new DatasetConfig { IndexReservedSize = 0 },
        });
        using var ds = store.OpenDataset("sparse-zero", "ds");

        ds.Write(100, Encoding.UTF8.GetBytes("a"));
        ds.Write(150, Encoding.UTF8.GetBytes("ccc"));
        ds.Write(120, Encoding.UTF8.GetBytes("bb"));

        var records = ds.Query(1, 200);
        Assert.Equal(3, records.Count);
        Assert.Equal(100, records[0].Timestamp);
        Assert.Equal(120, records[1].Timestamp);
        Assert.Equal(150, records[2].Timestamp);

        var lengths = ds.QueryLength(1, 200);
        Assert.Equal(3, lengths.Count);
        Assert.Equal(120, lengths[1].Timestamp);
        Assert.Equal(2U, lengths[1].Length);
    }

    [Fact]
    public void DatasetConfig_IndexReservedSize_ContinuousNonZeroRejected()
    {
        using var store = Store.Open(_tempDir);

        var ex = Assert.Throws<TmslException>(() => store.CreateDataset(
            "continuous-reserved",
            "ds",
            new CreateDatasetOptions
            {
                Config = new DatasetConfig
                {
                    IndexContinuous = 1,
                    IndexReservedSize = 1024,
                },
            }));

        Assert.Equal(TmslErrorCode.InvalidData, ex.Code);
        Assert.Contains("index_reserved_size", ex.Message);
    }

    [Fact]
    public void DatasetConfig_IndexReservedSize_ContinuousZeroAllowed()
    {
        using var store = Store.Open(_tempDir);
        store.CreateDataset("continuous-zero", "ds", new CreateDatasetOptions
        {
            Config = new DatasetConfig
            {
                IndexContinuous = 1,
                IndexReservedSize = 0,
            },
        });
        using var ds = store.OpenDataset("continuous-zero", "ds");

        ds.Write(100, Encoding.UTF8.GetBytes("a"));
        ds.Write(200, Encoding.UTF8.GetBytes("b"));

        var records = ds.Query(1, 300);
        Assert.Equal(2, records.Count);
        Assert.Equal(100, records[0].Timestamp);
        Assert.Equal(200, records[1].Timestamp);
    }

    [Fact]
    public void CreateDatasetOptions_DefaultConfig_CreateSucceeds()
    {
        using var store = Store.Open(_tempDir);
        store.CreateDataset("defcfg", "test", new CreateDatasetOptions());
        using var ds = store.OpenDataset("defcfg", "test");
        Assert.False(ds.IsClosed);
    }

    [Fact]
    public void CreateDatasetOptions_NullConfig_CreateSucceeds()
    {
        using var store = Store.Open(_tempDir);
        store.CreateDataset("nullcfg", "test", new CreateDatasetOptions { Config = null });
        using var ds = store.OpenDataset("nullcfg", "test");
        Assert.False(ds.IsClosed);
    }
}
