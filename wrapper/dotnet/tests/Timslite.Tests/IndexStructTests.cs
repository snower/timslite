using System;
using System.Collections.Generic;
using System.IO;
using System.Text;
using Timslite.Errors;

namespace Timslite.Tests;

public class IndexStructTests : IDisposable
{
    private readonly string _tempDir;
    private readonly Store _store;
    private readonly Dataset _w0;
    private readonly Dataset _w4;
    private readonly Dataset _w10;
    private readonly Dataset _w16;

    public IndexStructTests()
    {
        _tempDir = Path.Combine(
            Path.GetTempPath(),
            "timslite_dotnet_index_struct_" + Guid.NewGuid().ToString("N")
        );
        Directory.CreateDirectory(_tempDir);
        _store = Store.Open(_tempDir);
        _w0 = CreateDataset("w0", 0);
        _w4 = CreateDataset("w4", 4);
        _w10 = CreateDataset("w10", 10);
        _w16 = CreateDataset("w16", 16);
    }

    public void Dispose()
    {
        _w0.Dispose();
        _w4.Dispose();
        _w10.Dispose();
        _w16.Dispose();
        _store.Dispose();
        try
        {
            Directory.Delete(_tempDir, true);
        }
        catch { }
    }

    private static T Throws<T>(Action action) where T : Exception => Assert.Throws<T>(action);

    private Dataset CreateDataset(string type, uint indexDataSize)
    {
        _store.CreateDataset(
            "indexed",
            type,
            new CreateDatasetOptions
            {
                Config = new DatasetConfig { IndexDataSize = indexDataSize },
            }
        );
        return _store.OpenDataset("indexed", type);
    }

    [Fact]
    public void Encode_BigEndian_MatchesSpecBytes_AndDecodeReturnsExactTypes()
    {
        using var codec = _w10.CompileIndexStruct(">HBI");

        var bytes = codec.Encode(new object[] { 42, 7, 1000 });

        Assert.Equal(
            new byte[] { 0x00, 0x2a, 0x07, 0x00, 0x00, 0x03, 0xe8, 0x00, 0x00, 0x00 },
            bytes
        );

        var decoded = codec.Decode(bytes);
        Assert.Equal(3, decoded.Length);
        Assert.IsType<ushort>(decoded[0]);
        Assert.IsType<byte>(decoded[1]);
        Assert.IsType<uint>(decoded[2]);
        Assert.Equal((ushort)42, decoded[0]);
        Assert.Equal((byte)7, decoded[1]);
        Assert.Equal((uint)1000, decoded[2]);
    }

    [Fact]
    public void DefaultByteOrderIsBigEndian_AndLittleEndianRoundtrips()
    {
        using var defaultOrder = _w10.CompileIndexStruct("HBI");
        using var bigEndian = _w10.CompileIndexStruct(">HBI");
        Assert.Equal(
            bigEndian.Encode(new object[] { 42, 7, 1000 }),
            defaultOrder.Encode(new object[] { 42, 7, 1000 })
        );

        using var littleEndian = _w10.CompileIndexStruct("<HBI");
        var bytes = littleEndian.Encode(new object[] { 42, 7, 1000 });
        Assert.Equal(
            new byte[] { 0x2a, 0x00, 0x07, 0xe8, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00 },
            bytes
        );

        var decoded = littleEndian.Decode(bytes);
        Assert.Equal((ushort)42, decoded[0]);
        Assert.Equal((byte)7, decoded[1]);
        Assert.Equal((uint)1000, decoded[2]);
    }

    [Fact]
    public void FullWidthIntegers_PreserveMinAndMax()
    {
        using var codec = _w16.CompileIndexStruct("qQ");

        var decoded = codec.Decode(codec.Encode(new object[] { long.MinValue, ulong.MaxValue }));

        Assert.IsType<long>(decoded[0]);
        Assert.IsType<ulong>(decoded[1]);
        Assert.Equal(long.MinValue, decoded[0]);
        Assert.Equal(ulong.MaxValue, decoded[1]);
    }

    [Fact]
    public void Decode_MapsSignedWidthsToExactPrimitives()
    {
        using var codec = _w10.CompileIndexStruct("bhi");

        var decoded = codec.Decode(
            codec.Encode(new object[] { (sbyte)-5, (short)-300, -70000 })
        );

        Assert.IsType<sbyte>(decoded[0]);
        Assert.IsType<short>(decoded[1]);
        Assert.IsType<int>(decoded[2]);
        Assert.Equal((sbyte)-5, decoded[0]);
        Assert.Equal((short)-300, decoded[1]);
        Assert.Equal(-70000, decoded[2]);
    }

    [Fact]
    public void NonZeroTail_IsIgnoredOnDecode_AndZeroedOnEncode()
    {
        using var codec = _w10.CompileIndexStruct("HBI");

        var raw = new byte[] { 0x00, 0x2a, 0x07, 0x00, 0x00, 0x03, 0xe8, 0xde, 0xad, 0xbe };
        var decoded = codec.Decode(raw);
        Assert.Equal((ushort)42, decoded[0]);
        Assert.Equal((byte)7, decoded[1]);
        Assert.Equal((uint)1000, decoded[2]);

        // Re-encoding never preserves the undeclared tail.
        Assert.Equal(
            new byte[] { 0x00, 0x2a, 0x07, 0x00, 0x00, 0x03, 0xe8, 0x00, 0x00, 0x00 },
            codec.Encode(new object[] { 42, 7, 1000 })
        );
    }

    [Fact]
    public void Encode_RejectsWrongCount()
    {
        using var codec = _w10.CompileIndexStruct("HBI");

        var ex = Throws<TmslException>(() => codec.Encode(new object[] { 42, 7 }));
        Assert.Equal(TmslErrorCode.InvalidData, ex.Code);
    }

    [Fact]
    public void Decode_RejectsWrongLength()
    {
        using var codec = _w10.CompileIndexStruct("HBI");

        Throws<TmslException>(() => codec.Decode(new byte[9]));
        Throws<TmslException>(() => codec.Decode(new byte[11]));
    }

    [Fact]
    public void Encode_RejectsOutOfRangeAndCrossKindValues()
    {
        using var u8 = _w10.CompileIndexStruct("B");
        Throws<TmslException>(() => u8.Encode(new object[] { 300 }));
        Throws<TmslException>(() => u8.Encode(new object[] { -1L }));

        using var i64 = _w16.CompileIndexStruct("q");
        Throws<TmslException>(() => i64.Encode(new object[] { ulong.MaxValue }));

        using var u64 = _w16.CompileIndexStruct("Q");
        Throws<TmslException>(() => u64.Encode(new object[] { -1L }));

        using var i32 = _w4.CompileIndexStruct("i");
        Throws<TmslException>(() => i32.Encode(new object[] { 1.5d }));
    }

    [Fact]
    public void FloatFields_AcceptExactValues_AndRejectLossyNarrowing()
    {
        using var codec = _w4.CompileIndexStruct("f");

        Assert.Equal(
            new byte[] { 0x3f, 0xc0, 0x00, 0x00 },
            codec.Encode(new object[] { 1.5d })
        );
        Assert.Equal(
            new byte[] { 0x3f, 0xc0, 0x00, 0x00 },
            codec.Encode(new object[] { 1.5f })
        );

        Throws<TmslException>(() => codec.Encode(new object[] { 0.1d }));
    }

    [Fact]
    public void FloatFields_PreserveNegativeZero()
    {
        using var codec = _w4.CompileIndexStruct("f");
        var negativeZero = BitConverter.UInt32BitsToSingle(0x8000_0000u);

        var decoded = codec.Decode(codec.Encode(new object[] { negativeZero }));

        Assert.IsType<float>(decoded[0]);
        Assert.Equal(
            0x8000_0000u,
            BitConverter.SingleToUInt32Bits((float)decoded[0])
        );
    }

    [Fact]
    public void Encode_RejectsUnsupportedBoxedValues()
    {
        using var codec = _w10.CompileIndexStruct("HBI");

        Throws<ArgumentException>(() => codec.Encode(new object[] { true }));
        Throws<ArgumentException>(() => codec.Encode(new object[] { 1.5m }));
        Throws<ArgumentException>(() => codec.Encode(new object[] { DayOfWeek.Monday }));
        Throws<ArgumentException>(() => codec.Encode(new object[] { "42" }));
        Throws<ArgumentException>(() => codec.Encode(new object[] { null! }));
    }

    [Fact]
    public void Compile_RejectsUnsupportedAndOversizedFormats()
    {
        Throws<TmslException>(() => _w10.CompileIndexStruct("T"));
        Throws<TmslException>(() => _w10.CompileIndexStruct("X"));
        Throws<TmslException>(() => _w10.CompileIndexStruct("QQQ"));
        Throws<TmslException>(() => _w10.CompileIndexStruct(">"));
    }

    [Fact]
    public void EmptyLayout_OnZeroWidthDataset()
    {
        using var codec = _w0.CompileIndexStruct("");

        var bytes = codec.Encode(Array.Empty<object>());
        Assert.Empty(bytes);
        Assert.Empty(codec.Decode(bytes));
    }

    [Fact]
    public void DetachedCodec_SurvivesDatasetClose_AndDisposes()
    {
        var codec = _w10.CompileIndexStruct("HBI");
        var expected = codec.Encode(new object[] { 42, 7, 1000 });

        _w10.Dispose();

        var detached = codec.Encode(new object[] { 42, 7, 1000 });
        Assert.Equal(expected, detached);
        Assert.Equal((byte)7, codec.Decode(detached)[1]);

        codec.Dispose();
        Throws<ObjectDisposedException>(() => codec.Encode(new object[] { 42, 7, 1000 }));
        Throws<ObjectDisposedException>(() => codec.Decode(expected));
    }

    [Fact]
    public void EncodeWriteFilterReadDecode_EndToEnd()
    {
        using var codec = _w10.CompileIndexStruct("HBI");
        var indexData = codec.Encode(new object[] { 42, 7, 1000 });
        _w10.WriteWithIndexData(100, Encoding.UTF8.GetBytes("x"), indexData);

        using var filter = _w10.CompileIndexFilter(
            new Dictionary<string, object?>
            {
                ["H0"] = 42,
                ["B2"] = 7,
                ["I3"] = 1000,
            }
        );
        var matches = _w10.QueryWithIndexFilter(100, 100, filter);
        Assert.Single(matches);

        var record = _w10.ReadWithIndexData(100);
        Assert.NotNull(record);
        var decoded = codec.Decode(record!.IndexData);
        Assert.Equal((ushort)42, decoded[0]);
        Assert.Equal((byte)7, decoded[1]);
        Assert.Equal((uint)1000, decoded[2]);
    }
}
