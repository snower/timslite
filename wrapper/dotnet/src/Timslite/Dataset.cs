using System;
using System.Collections.Generic;
using Timslite.Errors;

namespace Timslite;

public sealed class Dataset : IDisposable
{
    private uniffi.timslite.DatasetBridge? _bridge;
    private bool _disposed;

    internal Dataset(uniffi.timslite.DatasetBridge bridge)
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

    public bool IsClosed => _disposed || (_bridge?.IsClosed() ?? true);

    public ulong Identifier
    {
        get
        {
            CheckNotClosed();
            return _bridge!.Identifier();
        }
    }

    /// <summary>
    /// Open (or reuse) a named dictionary owned by this dataset.
    /// </summary>
    /// <param name="dictionaryName">
    /// Dictionary file name. Only <c>[0-9A-Za-z_-]+</c> path components are valid.
    /// </param>
    /// <remarks>
    /// On a writable dataset a missing dictionary and its directory are created.
    /// On a read-only dataset a missing dictionary fails with
    /// <see cref="Errors.TmslErrorCode.NotFound"/> and nothing is created.
    /// Releasing the returned handle does not close the dataset.
    /// </remarks>
    /// <exception cref="ArgumentNullException"><paramref name="dictionaryName"/> is null.</exception>
    /// <exception cref="ObjectDisposedException">This dataset is closed.</exception>
    /// <exception cref="TmslException">The native dictionary could not be opened.</exception>
    public DatasetDictionary OpenDictionary(string dictionaryName)
    {
        CheckNotClosed();
        if (dictionaryName is null)
        {
            throw new ArgumentNullException(nameof(dictionaryName));
        }
        try
        {
            var bridge = _bridge!.OpenDictionary(dictionaryName);
            return new DatasetDictionary(bridge);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    internal uniffi.timslite.DatasetBridge Bridge
    {
        get
        {
            CheckNotClosed();
            return _bridge!;
        }
    }

    private void CheckNotClosed()
    {
        if (_disposed || _bridge is null)
        {
            throw new ObjectDisposedException(nameof(Dataset), "Dataset is closed");
        }
    }

    public void Write(long timestamp, byte[] data)
    {
        CheckNotClosed();
        try
        {
            _bridge!.Write(timestamp, data);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public void WriteNow(byte[] data)
    {
        CheckNotClosed();
        try
        {
            _bridge!.WriteNow(data);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public void Append(long timestamp, byte[] data)
    {
        CheckNotClosed();
        try
        {
            _bridge!.Append(timestamp, data);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public void AppendNow(byte[] data)
    {
        CheckNotClosed();
        try
        {
            _bridge!.AppendNow(data);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public void WriteWithIndexData(long timestamp, byte[] data, byte[] indexData)
    {
        CheckNotClosed();
        try
        {
            _bridge!.WriteWithIndexData(timestamp, data, indexData);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public void WriteNowWithIndexData(byte[] data, byte[] indexData)
    {
        CheckNotClosed();
        try
        {
            _bridge!.WriteNowWithIndexData(data, indexData);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public void AppendWithIndexData(long timestamp, byte[] data, byte[] indexData)
    {
        CheckNotClosed();
        try
        {
            _bridge!.AppendWithIndexData(timestamp, data, indexData);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public void AppendNowWithIndexData(byte[] data, byte[] indexData)
    {
        CheckNotClosed();
        try
        {
            _bridge!.AppendNowWithIndexData(data, indexData);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>Overwrite a subrange of the fixed-length custom index region.</summary>
    /// <param name="timestamp">Exact business timestamp of an existing record.</param>
    /// <param name="indexDataOffset">Signed byte offset into the custom-index region.</param>
    /// <param name="indexData">
    /// Replacement bytes. The range can stay within the dataset's <c>IndexDataSize</c>;
    /// an empty patch validates the target and offset and changes nothing.
    /// </param>
    /// <exception cref="TmslException">
    /// <see cref="TmslErrorCode.NotFound"/> for a missing or deleted record,
    /// <see cref="TmslErrorCode.InvalidData"/> for an out-of-range offset or patch,
    /// or <see cref="TmslErrorCode.Expired"/> for a retained-out timestamp.
    /// </exception>
    public void WriteIndexData(long timestamp, int indexDataOffset, byte[] indexData)
    {
        CheckNotClosed();
        try
        {
            _bridge!.WriteIndexData(timestamp, indexDataOffset, indexData);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public void Delete(long timestamp)
    {
        CheckNotClosed();
        try
        {
            _bridge!.Delete(timestamp);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public void Flush()
    {
        CheckNotClosed();
        try
        {
            _bridge!.Flush();
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public Record? Read(long timestamp)
    {
        CheckNotClosed();
        try
        {
            var result = _bridge!.Read(timestamp);
            return result is null ? null : ConvertRecord(result);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public Record? ReadLatest()
    {
        CheckNotClosed();
        try
        {
            var result = _bridge!.ReadLatest();
            return result is null ? null : ConvertRecord(result);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public RecordWithIndexData? ReadWithIndexData(long timestamp)
    {
        CheckNotClosed();
        try
        {
            var result = _bridge!.ReadWithIndexData(timestamp);
            return result is null ? null : ConvertRecordWithIndexData(result);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public RecordWithIndexData? ReadLatestWithIndexData()
    {
        CheckNotClosed();
        try
        {
            var result = _bridge!.ReadLatestWithIndexData();
            return result is null ? null : ConvertRecordWithIndexData(result);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>Read only the fixed-length custom index bytes for an exact timestamp.</summary>
    /// <remarks>
    /// Returns <c>null</c> when the record is missing, deleted or expired. The timestamp is
    /// exact; <c>-1</c> is not a latest shortcut. A matched zero-width slot returns a present
    /// record with empty <see cref="IndexDataRecord.IndexData"/>. The business payload is not
    /// read.
    /// </remarks>
    public IndexDataRecord? ReadIndexData(long timestamp)
    {
        CheckNotClosed();
        try
        {
            var result = _bridge!.ReadIndexData(timestamp);
            return result is null ? null : ConvertIndexDataRecord(result);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>Read only the custom index bytes for the latest written timestamp.</summary>
    /// <remarks>
    /// Returns <c>null</c> on an empty dataset or when the latest written record is missing,
    /// deleted or expired. It does not fall back to an earlier record.
    /// </remarks>
    public IndexDataRecord? ReadLatestIndexData()
    {
        CheckNotClosed();
        try
        {
            var result = _bridge!.ReadLatestIndexData();
            return result is null ? null : ConvertIndexDataRecord(result);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public bool ReadExist(long timestamp)
    {
        CheckNotClosed();
        try
        {
            return _bridge!.ReadExist(timestamp);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public uint? ReadLength(long timestamp)
    {
        CheckNotClosed();
        try
        {
            return _bridge!.ReadLength(timestamp);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>Read an exact-timestamp record whose index data matches a compiled filter.</summary>
    public Record? ReadWithIndexFilter(long timestamp, CompiledIndexFilter indexFilter)
    {
        CheckNotClosed();
        if (indexFilter is null)
        {
            throw new ArgumentNullException(nameof(indexFilter));
        }
        try
        {
            var result = _bridge!.ReadWithIndexFilter(timestamp, indexFilter.Bridge);
            return result is null ? null : ConvertRecord(result);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>
    /// Read the latest written record only when its index data matches; never falls back
    /// to an older matching record.
    /// </summary>
    public Record? ReadLatestWithIndexFilter(CompiledIndexFilter indexFilter)
    {
        CheckNotClosed();
        if (indexFilter is null)
        {
            throw new ArgumentNullException(nameof(indexFilter));
        }
        try
        {
            var result = _bridge!.ReadLatestWithIndexFilter(indexFilter.Bridge);
            return result is null ? null : ConvertRecord(result);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>Check whether an exact timestamp has visible data matching a compiled filter.</summary>
    public bool ReadExistWithIndexFilter(long timestamp, CompiledIndexFilter indexFilter)
    {
        CheckNotClosed();
        if (indexFilter is null)
        {
            throw new ArgumentNullException(nameof(indexFilter));
        }
        try
        {
            return _bridge!.ReadExistWithIndexFilter(timestamp, indexFilter.Bridge);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>
    /// Read the logical data length for an exact timestamp whose index data matches a
    /// compiled filter.
    /// </summary>
    public uint? ReadLengthWithIndexFilter(long timestamp, CompiledIndexFilter indexFilter)
    {
        CheckNotClosed();
        if (indexFilter is null)
        {
            throw new ArgumentNullException(nameof(indexFilter));
        }
        try
        {
            return _bridge!.ReadLengthWithIndexFilter(timestamp, indexFilter.Bridge);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>
    /// Count visible records in the inclusive range without reading data segments.
    /// </summary>
    public ulong Count(long startTs, long endTs)
    {
        CheckNotClosed();
        try
        {
            return _bridge!.Count(startTs, endTs);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>
    /// Count visible records whose index data matches a compiled filter in the inclusive
    /// range without reading data segments.
    /// </summary>
    public ulong CountWithIndexFilter(
        long startTs,
        long endTs,
        CompiledIndexFilter indexFilter
    )
    {
        CheckNotClosed();
        if (indexFilter is null)
        {
            throw new ArgumentNullException(nameof(indexFilter));
        }
        try
        {
            return _bridge!.CountWithIndexFilter(startTs, endTs, indexFilter.Bridge);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>
    /// Count visible records grouped into fixed-width periods across the inclusive range
    /// without reading data segments.
    /// </summary>
    /// <remarks>
    /// Rows are ascending by period start and omit empty periods. The period uses the
    /// dataset timestamp units and buckets align at zero; negative timestamps align
    /// downward, so <c>-1</c> with period <c>10</c> starts at <c>-10</c>.
    /// </remarks>
    /// <exception cref="ObjectDisposedException">This dataset is closed.</exception>
    /// <exception cref="TmslException">
    /// <see cref="TmslErrorCode.InvalidData"/> when the period is not positive or a period
    /// start exceeds the timestamp range.
    /// </exception>
    public IReadOnlyList<PeriodCount> CountByPeriod(long startTs, long endTs, long period)
    {
        CheckNotClosed();
        try
        {
            var results = _bridge!.CountByPeriod(startTs, endTs, period);
            var counts = new PeriodCount[results.Length];
            for (int i = 0; i < results.Length; i++)
            {
                var r = results[i];
                counts[i] = new PeriodCount(r.PeriodStart, r.Count);
            }
            return counts;
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>
    /// Count visible records whose index data matches a compiled filter, grouped into
    /// fixed-width periods across the inclusive range without reading data segments.
    /// </summary>
    /// <remarks>
    /// Rows are ascending by period start and omit empty periods. The filter width must
    /// match this dataset's index-data width, and validation still applies to reversed
    /// and empty ranges.
    /// </remarks>
    /// <exception cref="ArgumentNullException"><paramref name="indexFilter"/> is null.</exception>
    /// <exception cref="ObjectDisposedException">
    /// This dataset is closed or <paramref name="indexFilter"/> is released.
    /// </exception>
    /// <exception cref="TmslException">
    /// <see cref="TmslErrorCode.InvalidData"/> when the period is not positive, the filter
    /// width does not match, or a period start exceeds the timestamp range.
    /// </exception>
    public IReadOnlyList<PeriodCount> CountByPeriodWithIndexFilter(
        long startTs,
        long endTs,
        long period,
        CompiledIndexFilter indexFilter
    )
    {
        CheckNotClosed();
        if (indexFilter is null)
        {
            throw new ArgumentNullException(nameof(indexFilter));
        }
        try
        {
            var results = _bridge!.CountByPeriodWithIndexFilter(
                startTs,
                endTs,
                period,
                indexFilter.Bridge
            );
            var counts = new PeriodCount[results.Length];
            for (int i = 0; i < results.Length; i++)
            {
                var r = results[i];
                counts[i] = new PeriodCount(r.PeriodStart, r.Count);
            }
            return counts;
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public IReadOnlyList<Record> Query(long startTs, long endTs)
    {
        CheckNotClosed();
        try
        {
            var results = _bridge!.Query(startTs, endTs);
            var records = new Record[results.Length];
            for (int i = 0; i < results.Length; i++)
            {
                records[i] = ConvertRecord(results[i]);
            }
            return records;
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public byte[] QueryExist(long startTs, long endTs)
    {
        CheckNotClosed();
        try
        {
            return _bridge!.QueryExist(startTs, endTs);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public IReadOnlyList<LengthEntry> QueryLength(long startTs, long endTs)
    {
        CheckNotClosed();
        try
        {
            var results = _bridge!.QueryLength(startTs, endTs);
            var entries = new LengthEntry[results.Length];
            for (int i = 0; i < results.Length; i++)
            {
                var r = results[i];
                entries[i] = new LengthEntry(r.Timestamp, r.Length);
            }
            return entries;
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public QueryIterator QueryIter(long startTs, long endTs)
    {
        CheckNotClosed();
        try
        {
            var bridge = _bridge!.QueryIter(startTs, endTs);
            return new QueryIterator(bridge);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    public QueryLengthIterator QueryLengthIter(long startTs, long endTs)
    {
        CheckNotClosed();
        try
        {
            var bridge = _bridge!.QueryLengthIter(startTs, endTs);
            return new QueryLengthIterator(bridge);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>
    /// Compile an index filter against this dataset's fixed index-data width.
    /// </summary>
    /// <param name="indexFilter">
    /// Typed filter document. Keys named <c>$...</c> are query/field operators. Integer values
    /// must fit <see cref="long"/> or <see cref="ulong"/>; floating values keep floating token
    /// shape. Nested objects implement <see cref="IReadOnlyDictionary{TKey,TValue}"/> and list
    /// operands implement <see cref="System.Collections.IEnumerable"/>.
    /// </param>
    /// <returns>An opaque filter reusable across queries on this dataset.</returns>
    /// <exception cref="ArgumentException">
    /// The value contains an unsupported type, a non-finite float, an out-of-range integer,
    /// duplicate keys, an excessive nesting depth or a reference cycle.
    /// </exception>
    /// <exception cref="TmslException">The native filter compiler rejected the document.</exception>
    public CompiledIndexFilter CompileIndexFilter(IReadOnlyDictionary<string, object?> indexFilter)
    {
        CheckNotClosed();
        if (indexFilter is null)
        {
            throw new ArgumentNullException(nameof(indexFilter));
        }
        string json = IndexFilterJsonWriter.Serialize(indexFilter);
        try
        {
            var bridge = _bridge!.CompileIndexFilter(json);
            return new CompiledIndexFilter(bridge);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>
    /// Compile a fixed-length index codec against this dataset's <c>IndexDataSize</c>.
    /// </summary>
    /// <param name="format">
    /// Layout string such as <c>HBI</c> or <c>&lt;HBI</c>: optional byte-order
    /// prefix (<c>&gt;</c> big-endian default, <c>&lt;</c> little-endian) followed by
    /// type codes <c>b/B h/H i/I l/L q/Q f/d</c>. The layout may be shorter than the
    /// dataset width but never longer; <c>T</c> fields are rejected.
    /// </param>
    /// <returns>An opaque codec reusable after this dataset closes.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="format"/> is null.</exception>
    /// <exception cref="ObjectDisposedException">This dataset is closed.</exception>
    /// <exception cref="TmslException">The native compiler rejected the layout.</exception>
    public CompiledIndexStruct CompileIndexStruct(string format)
    {
        CheckNotClosed();
        if (format is null)
        {
            throw new ArgumentNullException(nameof(format));
        }
        try
        {
            var bridge = _bridge!.CompileIndexStruct(format);
            return new CompiledIndexStruct(bridge);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>Query records matching a compiled index filter.</summary>
    public IReadOnlyList<Record> QueryWithIndexFilter(
        long startTs,
        long endTs,
        CompiledIndexFilter indexFilter
    )
    {
        CheckNotClosed();
        if (indexFilter is null)
        {
            throw new ArgumentNullException(nameof(indexFilter));
        }
        try
        {
            var results = _bridge!.QueryWithIndexFilter(startTs, endTs, indexFilter.Bridge);
            var records = new Record[results.Length];
            for (int i = 0; i < results.Length; i++)
            {
                records[i] = ConvertRecord(results[i]);
            }
            return records;
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>Query the existence bitmap matching a compiled index filter.</summary>
    public byte[] QueryExistWithIndexFilter(
        long startTs,
        long endTs,
        CompiledIndexFilter indexFilter
    )
    {
        CheckNotClosed();
        if (indexFilter is null)
        {
            throw new ArgumentNullException(nameof(indexFilter));
        }
        try
        {
            return _bridge!.QueryExistWithIndexFilter(startTs, endTs, indexFilter.Bridge);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>Query record lengths matching a compiled index filter.</summary>
    public IReadOnlyList<LengthEntry> QueryLengthWithIndexFilter(
        long startTs,
        long endTs,
        CompiledIndexFilter indexFilter
    )
    {
        CheckNotClosed();
        if (indexFilter is null)
        {
            throw new ArgumentNullException(nameof(indexFilter));
        }
        try
        {
            var results = _bridge!.QueryLengthWithIndexFilter(startTs, endTs, indexFilter.Bridge);
            var entries = new LengthEntry[results.Length];
            for (int i = 0; i < results.Length; i++)
            {
                var r = results[i];
                entries[i] = new LengthEntry(r.Timestamp, r.Length);
            }
            return entries;
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>Create a live record iterator matching a compiled index filter.</summary>
    public QueryIterator QueryIterWithIndexFilter(
        long startTs,
        long endTs,
        CompiledIndexFilter indexFilter
    )
    {
        CheckNotClosed();
        if (indexFilter is null)
        {
            throw new ArgumentNullException(nameof(indexFilter));
        }
        try
        {
            var bridge = _bridge!.QueryIterWithIndexFilter(startTs, endTs, indexFilter.Bridge);
            return new QueryIterator(bridge);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    /// <summary>Create a live length iterator matching a compiled index filter.</summary>
    public QueryLengthIterator QueryLengthIterWithIndexFilter(
        long startTs,
        long endTs,
        CompiledIndexFilter indexFilter
    )
    {
        CheckNotClosed();
        if (indexFilter is null)
        {
            throw new ArgumentNullException(nameof(indexFilter));
        }
        try
        {
            var bridge = _bridge!.QueryLengthIterWithIndexFilter(
                startTs,
                endTs,
                indexFilter.Bridge
            );
            return new QueryLengthIterator(bridge);
        }
        catch (uniffi.timslite.TmslException e)
        {
            throw TmslException.FromUniFFI(e);
        }
    }

    private static Record ConvertRecord(uniffi.timslite.Record r)
    {
        return new Record(r.Timestamp, r.Data);
    }

    private static RecordWithIndexData ConvertRecordWithIndexData(uniffi.timslite.RecordWithIndexData r)
    {
        return new RecordWithIndexData(r.Timestamp, r.Data, r.IndexData);
    }

    private static IndexDataRecord ConvertIndexDataRecord(uniffi.timslite.IndexDataRecord r)
    {
        return new IndexDataRecord(r.Timestamp, r.IndexData);
    }
}
