namespace Timslite;

/// <summary>
/// Immutable per-dataset configuration overrides.
/// </summary>
public sealed record DatasetConfig
{
    public ulong? DataSegmentSize { get; init; }
    public ulong? IndexSegmentSize { get; init; }
    public ulong? InitialDataSegmentSize { get; init; }
    public ulong? InitialIndexSegmentSize { get; init; }
    public byte? CompressLevel { get; init; }
    public byte? CompressType { get; init; }
    public byte? IndexContinuous { get; init; }
    public ulong? RetentionWindow { get; init; }
    public ulong? TimestampUnitsPerSeconds { get; init; }
    public uint? IndexDataSize { get; init; }

    /// <summary>
    /// Sparse index tail reservation in bytes for out-of-order backfill.
    /// Unset uses core defaults (1024 sparse, 0 continuous); explicit 0 disables
    /// the reserve but still allows sparse backfill. Non-zero is rejected in
    /// continuous index mode.
    /// </summary>
    public ulong? IndexReservedSize { get; init; }

    public bool? EnableJournal { get; init; }

    internal uniffi.timslite.DatasetConfig ToNative()
    {
        return new uniffi.timslite.DatasetConfig(
            DataSegmentSize: DataSegmentSize,
            IndexSegmentSize: IndexSegmentSize,
            InitialDataSegmentSize: InitialDataSegmentSize,
            InitialIndexSegmentSize: InitialIndexSegmentSize,
            CompressLevel: CompressLevel,
            CompressType: CompressType,
            IndexContinuous: IndexContinuous,
            RetentionWindow: RetentionWindow,
            TimestampUnitsPerSeconds: TimestampUnitsPerSeconds,
            IndexDataSize: IndexDataSize,
            IndexReservedSize: IndexReservedSize,
            EnableJournal: EnableJournal
        );
    }
}
