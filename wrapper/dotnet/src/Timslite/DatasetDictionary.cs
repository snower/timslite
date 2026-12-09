using System;
using System.Collections.Generic;
using Timslite.Errors;

namespace Timslite;

/// <summary>
/// A named dictionary of UTF-8 keys with stable <see cref="uint"/> identifiers.
/// </summary>
/// <remarks>
/// The handle owns its dictionary state directly; it never reaches back into the
/// owning <see cref="Dataset"/>. The mapping is shared with other handles opened
/// from the same dataset. Disposing this handle does not close the dataset.
/// </remarks>
public sealed class DatasetDictionary : IDisposable
{
    private uniffi.timslite.DatasetDictionaryBridge? _bridge;
    private bool _disposed;

    internal DatasetDictionary(uniffi.timslite.DatasetDictionaryBridge bridge)
    {
        _bridge = bridge;
    }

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

    public bool IsClosed => _disposed || _bridge is null;

    /// <summary>
    /// Return the stable identifier for <paramref name="key"/>, allocating and
    /// persisting a new identifier when this is a writable dictionary and the key
    /// is unknown.
    /// </summary>
    /// <exception cref="ArgumentNullException"><paramref name="key"/> is null.</exception>
    /// <exception cref="TmslException">
    /// The key is invalid, the dictionary is read-only and the key is unknown, or
    /// the owning dataset has been closed.
    /// </exception>
    /// <exception cref="ObjectDisposedException">This handle is disposed.</exception>
    public uint KeyIdentifier(string key)
    {
        CheckNotClosed();
        if (key is null)
        {
            throw new ArgumentNullException(nameof(key));
        }
        try
        {
            return _bridge!.KeyIdentifier(key);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>
    /// List every loaded key ordered by its numeric identifier.
    /// </summary>
    /// <exception cref="TmslException">The owning dataset has been closed.</exception>
    /// <exception cref="ObjectDisposedException">This handle is disposed.</exception>
    public IReadOnlyList<string> ListKeys()
    {
        CheckNotClosed();
        try
        {
            return _bridge!.ListKeys();
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    private void CheckNotClosed()
    {
        if (_disposed || _bridge is null)
        {
            throw new ObjectDisposedException(nameof(DatasetDictionary), "DatasetDictionary is closed");
        }
    }
}