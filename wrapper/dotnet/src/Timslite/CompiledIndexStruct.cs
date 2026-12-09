using System;
using System.Collections.Generic;
using Timslite.Errors;

namespace Timslite;

/// <summary>
/// An opaque, reusable fixed-length index codec compiled against one dataset's
/// <c>IndexDataSize</c>.
/// </summary>
/// <remarks>
/// Create one with <see cref="Dataset.CompileIndexStruct(string)"/>. The compiled
/// layout owns no dataset reference, so <see cref="Encode"/> and
/// <see cref="Decode"/> keep working after the originating dataset is closed.
/// Values use native CLR primitives only: the eight integral types plus
/// <see cref="float"/> and <see cref="double"/>.
/// </remarks>
public sealed class CompiledIndexStruct : IDisposable
{
    private uniffi.timslite.CompiledIndexStructBridge? _bridge;
    private bool _disposed;

    internal CompiledIndexStruct(uniffi.timslite.CompiledIndexStructBridge bridge)
    {
        _bridge = bridge;
    }

    /// <summary>Encode one native value per declared field into exactly the dataset's index width.</summary>
    /// <param name="values">
    /// Boxed <see cref="sbyte"/>, <see cref="byte"/>, <see cref="short"/>,
    /// <see cref="ushort"/>, <see cref="int"/>, <see cref="uint"/>, <see cref="long"/>,
    /// <see cref="ulong"/>, <see cref="float"/> or <see cref="double"/> values.
    /// Booleans, decimals, enums, strings, nulls and other objects are rejected.
    /// </param>
    /// <returns>Index bytes accepted by the <c>*WithIndexData</c> write methods.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="values"/> is null.</exception>
    /// <exception cref="ArgumentException">A value has an unsupported type.</exception>
    /// <exception cref="ObjectDisposedException">This codec is released.</exception>
    /// <exception cref="TmslException">The layout rejected the value count or a lossy conversion.</exception>
    public byte[] Encode(IReadOnlyList<object> values)
    {
        if (values is null)
        {
            throw new ArgumentNullException(nameof(values));
        }

        var bridge = Bridge;
        var native = new uniffi.timslite.IndexStructValue[values.Count];
        for (int i = 0; i < values.Count; i++)
        {
            native[i] = ToNative(values[i]);
        }

        try
        {
            return bridge.Encode(native);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>Decode index bytes that are exactly the dataset's index width.</summary>
    /// <param name="indexData">Exact-length index bytes from a <c>*WithIndexData</c> read.</param>
    /// <returns>One boxed CLR primitive per declared field, in layout order.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="indexData"/> is null.</exception>
    /// <exception cref="ObjectDisposedException">This codec is released.</exception>
    /// <exception cref="TmslException">The buffer length does not match the dataset width.</exception>
    public object[] Decode(byte[] indexData)
    {
        if (indexData is null)
        {
            throw new ArgumentNullException(nameof(indexData));
        }

        uniffi.timslite.IndexStructValue[] native;
        try
        {
            native = Bridge.Decode(indexData);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }

        var result = new object[native.Length];
        for (int i = 0; i < native.Length; i++)
        {
            result[i] = FromNative(native[i]);
        }
        return result;
    }

    /// <summary>Release the native compiled layout.</summary>
    public void Dispose()
    {
        if (!_disposed)
        {
            _disposed = true;
            _bridge?.Destroy();
            _bridge = null;
        }
        GC.SuppressFinalize(this);
    }

    private uniffi.timslite.CompiledIndexStructBridge Bridge
    {
        get
        {
            if (_disposed || _bridge is null)
            {
                throw new ObjectDisposedException(
                    nameof(CompiledIndexStruct),
                    "Compiled index struct is released"
                );
            }
            return _bridge;
        }
    }

    private static uniffi.timslite.IndexStructValue ToNative(object? value)
    {
        return value switch
        {
            sbyte v => new uniffi.timslite.IndexStructValue.I8(v),
            byte v => new uniffi.timslite.IndexStructValue.U8(v),
            short v => new uniffi.timslite.IndexStructValue.I16(v),
            ushort v => new uniffi.timslite.IndexStructValue.U16(v),
            int v => new uniffi.timslite.IndexStructValue.I32(v),
            uint v => new uniffi.timslite.IndexStructValue.U32(v),
            long v => new uniffi.timslite.IndexStructValue.I64(v),
            ulong v => new uniffi.timslite.IndexStructValue.U64(v),
            float v => new uniffi.timslite.IndexStructValue.F32(BitConverter.SingleToUInt32Bits(v)),
            double v => new uniffi.timslite.IndexStructValue.F64(BitConverter.DoubleToUInt64Bits(v)),
            null => throw new ArgumentException(
                "Index struct values cannot contain null",
                nameof(value)
            ),
            _ => throw new ArgumentException(
                $"Unsupported index struct value type '{value.GetType()}'",
                nameof(value)
            ),
        };
    }

    private static object FromNative(uniffi.timslite.IndexStructValue value)
    {
        // Each arm is cast to object explicitly: a numeric switch expression would
        // otherwise infer `double` as the best common type for every arm.
        return value switch
        {
            uniffi.timslite.IndexStructValue.I8 v => (object)v.Value,
            uniffi.timslite.IndexStructValue.U8 v => (object)v.Value,
            uniffi.timslite.IndexStructValue.I16 v => (object)v.Value,
            uniffi.timslite.IndexStructValue.U16 v => (object)v.Value,
            uniffi.timslite.IndexStructValue.I32 v => (object)v.Value,
            uniffi.timslite.IndexStructValue.U32 v => (object)v.Value,
            uniffi.timslite.IndexStructValue.I64 v => (object)v.Value,
            uniffi.timslite.IndexStructValue.U64 v => (object)v.Value,
            uniffi.timslite.IndexStructValue.F32 v =>
                (object)BitConverter.UInt32BitsToSingle(v.Bits),
            uniffi.timslite.IndexStructValue.F64 v =>
                (object)BitConverter.UInt64BitsToDouble(v.Bits),
            _ => throw new InvalidOperationException("Unknown compiled index struct value"),
        };
    }
}