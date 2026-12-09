using System;
using System.Collections.Generic;
using System.IO;
using Timslite.Errors;

namespace Timslite.Tests;

public class DatasetDictionaryTests : IDisposable
{
    private readonly string _tempDir;

    public DatasetDictionaryTests()
    {
        _tempDir = Path.Combine(
            Path.GetTempPath(),
            "timslite_dotnet_dictionary_" + Guid.NewGuid().ToString("N")
        );
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        try { Directory.Delete(_tempDir, true); } catch { }
    }

    [Fact]
    public void KeyIdentifier_AllocatesStableIdsInCallOrder()
    {
        using var store = Store.Open(_tempDir);
        store.CreateDataset("metrics", "gauge");
        using var ds = store.OpenDataset("metrics", "gauge");
        using var dictionary = ds.OpenDictionary("station");

        // Allocate in an order that differs from lexicographic order so the
        // list result proves IDs, not key text, define the order.
        Assert.Equal(1u, dictionary.KeyIdentifier("zebra"));
        Assert.Equal(2u, dictionary.KeyIdentifier("Apple"));
        Assert.Equal(3u, dictionary.KeyIdentifier("北京北站"));

        // Repeating a known key returns the original ID and allocates nothing.
        Assert.Equal(2u, dictionary.KeyIdentifier("Apple"));
        Assert.Equal(1u, dictionary.KeyIdentifier("zebra"));

        Assert.Equal(
            new[] { "zebra", "Apple", "北京北站" },
            dictionary.ListKeys()
        );
    }

    [Fact]
    public void KeyIdentifier_PersistsAcrossReopen()
    {
        using (var store = Store.Open(_tempDir))
        {
            store.CreateDataset("metrics", "gauge");
            using var ds = store.OpenDataset("metrics", "gauge");
            using var dictionary = ds.OpenDictionary("station");
            Assert.Equal(1u, dictionary.KeyIdentifier("Shanghai West"));
            Assert.Equal(2u, dictionary.KeyIdentifier("广州南站"));
        }

        using (var store = Store.Open(_tempDir))
        {
            using var ds = store.OpenDataset("metrics", "gauge");
            using var dictionary = ds.OpenDictionary("station");
            Assert.Equal(1u, dictionary.KeyIdentifier("Shanghai West"));
            Assert.Equal(2u, dictionary.KeyIdentifier("广州南站"));
            // A new allocation continues the persisted sequence.
            Assert.Equal(3u, dictionary.KeyIdentifier("east"));
            Assert.Equal(
                new[] { "Shanghai West", "广州南站", "east" },
                dictionary.ListKeys()
            );
        }
    }

    [Fact]
    public void KeyIdentifier_PreservesEmbeddedNulAndWhitespace()
    {
        using var store = Store.Open(_tempDir);
        store.CreateDataset("metrics", "gauge");
        using var ds = store.OpenDataset("metrics", "gauge");
        using var dictionary = ds.OpenDictionary("station");

        string key = "  a\0b  ";
        Assert.Equal(1u, dictionary.KeyIdentifier(key));
        Assert.Equal(1u, dictionary.KeyIdentifier(key));
        Assert.Equal(new[] { key }, dictionary.ListKeys());
    }

    [Fact]
    public void ReadOnly_ReadsSnapshotAndRejectsUnknownKeys()
    {
        using (var store = Store.Open(_tempDir))
        {
            store.CreateDataset("metrics", "gauge");
            using var ds = store.OpenDataset("metrics", "gauge");
            using var dictionary = ds.OpenDictionary("station");
            Assert.Equal(1u, dictionary.KeyIdentifier("north"));
            Assert.Equal(2u, dictionary.KeyIdentifier("south"));
        }

        using (var store = Store.Open(_tempDir, new StoreConfig { ReadOnly = true }))
        {
            using var ds = store.OpenDataset("metrics", "gauge");
            using var dictionary = ds.OpenDictionary("station");

            Assert.Equal(1u, dictionary.KeyIdentifier("north"));
            Assert.Equal(new[] { "north", "south" }, dictionary.ListKeys());

            var ex = Assert.Throws<TmslException>(() => dictionary.KeyIdentifier("east"));
            Assert.Equal(TmslErrorCode.NotFound, ex.Code);
        }
    }

    [Fact]
    public void ReadOnly_MissingDictionary_DoesNotCreateFile()
    {
        using (var store = Store.Open(_tempDir))
        {
            store.CreateDataset("metrics", "gauge");
        }

        using (var store = Store.Open(_tempDir, new StoreConfig { ReadOnly = true }))
        {
            using var ds = store.OpenDataset("metrics", "gauge");
            var ex = Assert.Throws<TmslException>(() => ds.OpenDictionary("missing"));
            Assert.Equal(TmslErrorCode.NotFound, ex.Code);
        }

        Assert.False(
            Directory.Exists(Path.Combine(_tempDir, "metrics", "gauge", "dictionary"))
                && File.Exists(Path.Combine(_tempDir, "metrics", "gauge", "dictionary", "missing"))
        );
    }

    [Fact]
    public void InvalidKey_MapsToInvalidData()
    {
        using var store = Store.Open(_tempDir);
        store.CreateDataset("metrics", "gauge");
        using var ds = store.OpenDataset("metrics", "gauge");
        using var dictionary = ds.OpenDictionary("station");

        var empty = Assert.Throws<TmslException>(() => dictionary.KeyIdentifier(""));
        Assert.Equal(TmslErrorCode.InvalidData, empty.Code);

        var comma = Assert.Throws<TmslException>(() => dictionary.KeyIdentifier("a,b"));
        Assert.Equal(TmslErrorCode.InvalidData, comma.Code);
    }

    [Fact]
    public void Dispose_ClosesDictionaryHandleButNotDataset()
    {
        using var store = Store.Open(_tempDir);
        store.CreateDataset("metrics", "gauge");
        using var ds = store.OpenDataset("metrics", "gauge");

        var dictionary = ds.OpenDictionary("station");
        Assert.Equal(1u, dictionary.KeyIdentifier("north"));

        dictionary.Dispose();
        Assert.True(dictionary.IsClosed);
        Assert.Throws<ObjectDisposedException>(() => dictionary.KeyIdentifier("north"));
        Assert.Throws<ObjectDisposedException>(() => dictionary.ListKeys());

        // Releasing one dictionary handle must not close the owning dataset.
        Assert.False(ds.IsClosed);
        using var reopened = ds.OpenDictionary("station");
        Assert.Equal(1u, reopened.KeyIdentifier("north"));
    }

    [Fact]
    public void OpenDictionary_InvalidName_MapsToInvalidData()
    {
        using var store = Store.Open(_tempDir);
        store.CreateDataset("metrics", "gauge");
        using var ds = store.OpenDataset("metrics", "gauge");

        var ex = Assert.Throws<TmslException>(() => ds.OpenDictionary("bad/name"));
        Assert.Equal(TmslErrorCode.InvalidData, ex.Code);
    }

    [Fact]
    public void StoreDispose_InvalidatesRetainedDictionaryHandle()
    {
        var store = Store.Open(_tempDir);
        store.CreateDataset("metrics", "gauge");
        var ds = store.OpenDataset("metrics", "gauge");
        var dictionary = ds.OpenDictionary("station");
        Assert.Equal(1u, dictionary.KeyIdentifier("north"));

        store.Dispose();

        // The retained handle must not keep a writable dictionary alive after
        // the Store released its writer lock. Both stale reads and stale
        // allocations fail.
        var read = Assert.Throws<TmslException>(() => dictionary.KeyIdentifier("north"));
        Assert.Equal(TmslErrorCode.InvalidData, read.Code);
        var write = Assert.Throws<TmslException>(() => dictionary.KeyIdentifier("south"));
        Assert.Equal(TmslErrorCode.InvalidData, write.Code);
        Assert.Throws<TmslException>(() => dictionary.ListKeys());

        // Reopening the same path must not observe a stale allocation; "south"
        // is allocated exactly once, after the stale handle was invalidated.
        using (var reopened = Store.Open(_tempDir))
        using (var reopenedDs = reopened.OpenDataset("metrics", "gauge"))
        using (var reopenedDictionary = reopenedDs.OpenDictionary("station"))
        {
            Assert.Equal(1u, reopenedDictionary.KeyIdentifier("north"));
            Assert.Equal(2u, reopenedDictionary.KeyIdentifier("south"));
        }

        dictionary.Dispose();
        ds.Dispose();
    }

    [Fact]
    public void DropDataset_InvalidatesRetainedDictionaryHandle()
    {
        using var store = Store.Open(_tempDir);
        store.CreateDataset("metrics", "gauge");
        var ds = store.OpenDataset("metrics", "gauge");
        var dictionary = ds.OpenDictionary("station");
        Assert.Equal(1u, dictionary.KeyIdentifier("north"));

        store.DropDataset("metrics", "gauge");

        var ex = Assert.Throws<TmslException>(() => dictionary.KeyIdentifier("north"));
        Assert.Equal(TmslErrorCode.InvalidData, ex.Code);

        dictionary.Dispose();
        ds.Dispose();
    }
}