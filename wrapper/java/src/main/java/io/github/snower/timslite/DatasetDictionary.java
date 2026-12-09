package io.github.snower.timslite;

import io.github.snower.timslite.errors.TmslException;
import java.util.List;

/**
 * A handle to a named dataset dictionary with stable {@code u32} key IDs.
 *
 * <p>A dictionary maps a small, append-only set of business keys to numeric
 * identifiers. The native storage engine owns the mapping; this class only
 * translates calls and owns one native dictionary handle. New keys allocate
 * the next ID on writable datasets, while read-only datasets return
 * {@link io.github.snower.timslite.errors.NotFoundException} for unknown keys.</p>
 *
 * <p>IDs are unsigned 32-bit values exposed as Java {@code long} in the range
 * {@code 0..4294967295}. Keys are UTF-8 strings and are preserved losslessly,
 * including spaces, non-ASCII text, and embedded NUL characters.</p>
 *
 * <p>Closing this handle releases only the native dictionary handle; it does
 * not close the owning dataset. Closing the owning dataset invalidates every
 * handle opened from it. Prefer try-with-resources:</p>
 *
 * <pre>{@code
 * try (DatasetDictionary dictionary = dataset.openDictionary("station")) {
 *     long northId = dictionary.keyIdentifier("north");
 *     List<String> keys = dictionary.listKeys();
 * }
 * }</pre>
 */
public final class DatasetDictionary implements AutoCloseable {
    private final Dataset owner;
    private final io.github.snower.timslite.uniffi.DatasetDictionaryBridge bridge;
    private boolean closed;

    DatasetDictionary(Dataset owner,
                      io.github.snower.timslite.uniffi.DatasetDictionaryBridge bridge) {
        this.owner = owner;
        this.bridge = bridge;
        this.closed = false;
    }

    private void checkUsable() {
        if (closed) {
            throw new IllegalStateException("DatasetDictionary is closed");
        }
        if (owner.isClosed()) {
            throw new IllegalStateException("Dataset is closed");
        }
    }

    /**
     * Returns the stable identifier for {@code key}.
     *
     * <p>On a writable dataset an unknown key is allocated and persisted before
     * this method returns. On a read-only dataset an unknown key throws
     * {@link io.github.snower.timslite.errors.NotFoundException} and allocates
     * nothing.</p>
     *
     * @param key dictionary key; must not be empty or contain comma, CR, or LF
     * @return the unsigned 32-bit identifier as a non-negative Java {@code long}
     * @throws IllegalStateException if this handle or its dataset is closed
     * @throws io.github.snower.timslite.errors.InvalidDataException if the key is invalid
     * @throws io.github.snower.timslite.errors.NotFoundException if a read-only dictionary has no such key
     * @throws TmslException if the lookup or allocation fails
     */
    public long keyIdentifier(String key) {
        checkUsable();
        try {
            return UniFFIBridge.keyIdentifier(bridge, key);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Returns every loaded key ordered by ascending numeric identifier.
     *
     * <p>The returned list is a snapshot; later allocations are not reflected
     * in a previously returned list. An empty dictionary returns an empty
     * list.</p>
     *
     * @return keys ordered by identifier
     * @throws IllegalStateException if this handle or its dataset is closed
     * @throws TmslException if the snapshot cannot be read
     */
    public List<String> listKeys() {
        checkUsable();
        try {
            return bridge.listKeys();
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Returns whether this dictionary handle has been closed.
     *
     * @return {@code true} if {@link #close()} has been called
     */
    public boolean isClosed() {
        return closed;
    }

    /** Releases this native dictionary handle without closing the dataset. */
    @Override
    public void close() {
        if (!closed) {
            closed = true;
            bridge.close();
        }
    }
}