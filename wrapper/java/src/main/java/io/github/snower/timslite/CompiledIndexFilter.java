package io.github.snower.timslite;

/**
 * An opaque compiled index filter bound to a dataset's immutable index-data
 * width.
 *
 * <p>The value is produced by {@link Dataset#compileIndexFilter(java.util.Map)}
 * and can be reused across filtered queries and iterators while it is open.
 * Iterators keep their own native reference, so closing this handle after
 * creating an iterator does not invalidate that iterator.</p>
 *
 * <p>Compiled filters are not bound to a dataset instance, only to the index
 * width used at compilation. Reusing a filter against a dataset with a
 * different {@code indexDataSize} is rejected with
 * {@link io.github.snower.timslite.errors.InvalidDataException}.</p>
 *
 * <p>This class implements {@link AutoCloseable}. Prefer try-with-resources:</p>
 *
 * <pre>{@code
 * try (CompiledIndexFilter filter = ds.compileIndexFilter(indexFilter)) {
 *     List<Record> records = ds.queryWithIndexFilter(0L, 100L, filter);
 * }
 * }</pre>
 */
public final class CompiledIndexFilter implements AutoCloseable {
    private final io.github.snower.timslite.uniffi.CompiledIndexFilterBridge bridge;
    private boolean closed;

    CompiledIndexFilter(io.github.snower.timslite.uniffi.CompiledIndexFilterBridge bridge) {
        this.bridge = bridge;
        this.closed = false;
    }

    io.github.snower.timslite.uniffi.CompiledIndexFilterBridge bridge() {
        checkNotClosed();
        return bridge;
    }

    void checkNotClosed() {
        if (closed) {
            throw new IllegalStateException("CompiledIndexFilter is closed");
        }
    }

    /**
     * Returns whether this compiled filter has been closed.
     *
     * @return {@code true} if {@link #close()} has been called
     */
    public boolean isClosed() {
        return closed;
    }

    /** Releases the native compiled-filter handle. */
    @Override
    public void close() {
        if (!closed) {
            closed = true;
            bridge.close();
        }
    }
}