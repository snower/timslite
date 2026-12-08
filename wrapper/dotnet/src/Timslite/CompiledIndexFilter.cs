using System;

namespace Timslite;

/// <summary>
/// An opaque, reusable index filter compiled against one dataset's fixed index-data width.
/// </summary>
/// <remarks>
/// Create a filter with <see cref="Dataset.CompileIndexFilter(System.Collections.Generic.IReadOnlyDictionary{string, object})"/>
/// and reuse it across queries on the same dataset. The filter is not required after an iterator
/// has been created: iterators keep their own compiled copy.
/// </remarks>
public sealed class CompiledIndexFilter : IDisposable
{
    private uniffi.timslite.CompiledIndexFilterBridge? _bridge;
    private bool _disposed;

    internal CompiledIndexFilter(uniffi.timslite.CompiledIndexFilterBridge bridge)
    {
        _bridge = bridge;
    }

    /// <summary>Release the native compiled filter.</summary>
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

    internal uniffi.timslite.CompiledIndexFilterBridge Bridge
    {
        get
        {
            if (_disposed || _bridge is null)
            {
                throw new ObjectDisposedException(
                    nameof(CompiledIndexFilter),
                    "Compiled index filter is released"
                );
            }
            return _bridge;
        }
    }
}