package io.github.snower.timslite;

import io.github.snower.timslite.errors.TmslException;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;

/**
 * An opaque compiled fixed-length index layout bound to a dataset's immutable
 * {@code indexDataSize}.
 *
 * <p>The value is produced by {@link Dataset#compileIndexStruct(String)} and
 * turns Java numbers into the exact {@code index_data} bytes accepted by
 * {@code writeWithIndexData}, and turns such bytes back into numbers.</p>
 *
 * <p>The codec owns only the validated layout and byte order, never the
 * dataset. It keeps working after the originating dataset (and store) is
 * closed, and its value conversions stay in the Rust core. This class
 * implements {@link AutoCloseable}; prefer try-with-resources:</p>
 *
 * <pre>{@code
 * try (CompiledIndexStruct codec = ds.compileIndexStruct(">HBI")) {
 *     byte[] indexData = codec.encode(Arrays.asList(42, 7, 1000));
 *     List<Number> values = codec.decode(indexData);
 * }
 * }</pre>
 *
 * <p>Encoding accepts {@link Byte}, {@link Short}, {@link Integer},
 * {@link Long}, {@link BigInteger} within the signed/unsigned 64-bit union,
 * {@link Float} and {@link Double}. Decoding preserves the stored field width:
 * signed integers decode to the matching primitive box, unsigned integers
 * widen to {@code Short}/{@code Integer}/{@code Long}/{@link BigInteger}, and
 * floating point values decode to {@link Float}/{@link Double}. No implicit
 * integer/floating point conversion is performed.</p>
 *
 * <p>Instances are not thread-safe. Synchronize externally when sharing a
 * codec across threads.</p>
 */
public final class CompiledIndexStruct implements AutoCloseable {
    private static final BigInteger I64_MIN = BigInteger.valueOf(Long.MIN_VALUE);
    private static final BigInteger I64_MAX = BigInteger.valueOf(Long.MAX_VALUE);
    private static final BigInteger U64_MAX = new BigInteger("18446744073709551615");

    private final io.github.snower.timslite.uniffi.CompiledIndexStructBridge bridge;
    private boolean closed;

    CompiledIndexStruct(io.github.snower.timslite.uniffi.CompiledIndexStructBridge bridge) {
        this.bridge = bridge;
        this.closed = false;
    }

    /**
     * Encodes one value per declared field into exactly {@code indexDataSize}
     * bytes.
     *
     * <p>Undeclared trailing bytes are zero-filled. Any invalid value, wrong
     * argument count or layout conversion failure throws without producing a
     * partial buffer.</p>
     *
     * @param values one number per declared field, in layout order
     * @return the complete index-data buffer
     * @throws IllegalArgumentException if the list, an element or a number is
     *         invalid or outside the supported 64-bit union
     * @throws io.github.snower.timslite.errors.InvalidDataException if the
     *         count is wrong or a value cannot be represented exactly
     * @throws TmslException if encoding fails
     */
    public byte[] encode(List<? extends Number> values) {
        checkNotClosed();
        List<io.github.snower.timslite.uniffi.IndexStructValue> bridged = toBridgeValues(values);
        try {
            return KotlinConversions.fromUByteList(bridge.encode(bridged));
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Decodes an index-data buffer that is exactly {@code indexDataSize} long.
     *
     * <p>Undeclared trailing bytes are ignored, even when nonzero.</p>
     *
     * @param indexData complete index-data buffer
     * @return decoded values in layout order
     * @throws IllegalArgumentException if the buffer is {@code null}
     * @throws io.github.snower.timslite.errors.InvalidDataException if the
     *         buffer length does not match the compiled layout width
     * @throws TmslException if decoding fails
     */
    public List<Number> decode(byte[] indexData) {
        checkNotClosed();
        if (indexData == null) {
            throw new IllegalArgumentException("index data must not be null");
        }
        try {
            List<io.github.snower.timslite.uniffi.IndexStructValue> bridged =
                    bridge.decode(KotlinConversions.toUByteList(indexData));
            List<Number> result = new ArrayList<>(bridged.size());
            for (io.github.snower.timslite.uniffi.IndexStructValue value : bridged) {
                result.add(toJavaNumber(value));
            }
            return result;
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    private static List<io.github.snower.timslite.uniffi.IndexStructValue> toBridgeValues(
            List<? extends Number> values) {
        if (values == null) {
            throw new IllegalArgumentException("values must not be null");
        }
        Object[] raw = values.toArray();
        List<io.github.snower.timslite.uniffi.IndexStructValue> bridged =
                new ArrayList<>(raw.length);
        for (Object element : raw) {
            bridged.add(toBridgeValue(element));
        }
        return bridged;
    }

    private static io.github.snower.timslite.uniffi.IndexStructValue toBridgeValue(Object element) {
        if (element == null) {
            throw new IllegalArgumentException("values must not contain null");
        }
        if (element instanceof Byte) {
            return new io.github.snower.timslite.uniffi.IndexStructValue.Int8(((Byte) element).byteValue());
        }
        if (element instanceof Short) {
            return new io.github.snower.timslite.uniffi.IndexStructValue.Int16(((Short) element).shortValue());
        }
        if (element instanceof Integer) {
            return new io.github.snower.timslite.uniffi.IndexStructValue.Int32(((Integer) element).intValue());
        }
        if (element instanceof Long) {
            return new io.github.snower.timslite.uniffi.IndexStructValue.Int64(((Long) element).longValue());
        }
        if (element instanceof BigInteger) {
            return toBridgeBigInteger((BigInteger) element);
        }
        if (element instanceof Float) {
            return new io.github.snower.timslite.uniffi.IndexStructValue.Float32(
                    Float.floatToRawIntBits(((Float) element).floatValue()));
        }
        if (element instanceof Double) {
            return new io.github.snower.timslite.uniffi.IndexStructValue.Float64(
                    Double.doubleToRawLongBits(((Double) element).doubleValue()));
        }
        throw new IllegalArgumentException(
                "unsupported index value type: " + element.getClass().getName());
    }

    private static io.github.snower.timslite.uniffi.IndexStructValue toBridgeBigInteger(
            BigInteger value) {
        if (value.compareTo(I64_MIN) < 0 || value.compareTo(U64_MAX) > 0) {
            throw new IllegalArgumentException(
                    "integer " + value + " is outside the signed/unsigned 64-bit union");
        }
        if (value.signum() >= 0 && value.compareTo(I64_MAX) > 0) {
            // Positive values above i64::MAX travel as the u64 bit pattern.
            return new io.github.snower.timslite.uniffi.IndexStructValue.Uint64(value.longValue());
        }
        return new io.github.snower.timslite.uniffi.IndexStructValue.Int64(value.longValue());
    }

    private static Number toJavaNumber(io.github.snower.timslite.uniffi.IndexStructValue value) {
        if (value instanceof io.github.snower.timslite.uniffi.IndexStructValue.Int8) {
            return Byte.valueOf(((io.github.snower.timslite.uniffi.IndexStructValue.Int8) value).getValue());
        }
        if (value instanceof io.github.snower.timslite.uniffi.IndexStructValue.Uint8) {
            return Short.valueOf(((io.github.snower.timslite.uniffi.IndexStructValue.Uint8) value).getValue());
        }
        if (value instanceof io.github.snower.timslite.uniffi.IndexStructValue.Int16) {
            return Short.valueOf(((io.github.snower.timslite.uniffi.IndexStructValue.Int16) value).getValue());
        }
        if (value instanceof io.github.snower.timslite.uniffi.IndexStructValue.Uint16) {
            return Integer.valueOf(((io.github.snower.timslite.uniffi.IndexStructValue.Uint16) value).getValue());
        }
        if (value instanceof io.github.snower.timslite.uniffi.IndexStructValue.Int32) {
            return Integer.valueOf(((io.github.snower.timslite.uniffi.IndexStructValue.Int32) value).getValue());
        }
        if (value instanceof io.github.snower.timslite.uniffi.IndexStructValue.Uint32) {
            return Long.valueOf(((io.github.snower.timslite.uniffi.IndexStructValue.Uint32) value).getValue());
        }
        if (value instanceof io.github.snower.timslite.uniffi.IndexStructValue.Int64) {
            return Long.valueOf(((io.github.snower.timslite.uniffi.IndexStructValue.Int64) value).getValue());
        }
        if (value instanceof io.github.snower.timslite.uniffi.IndexStructValue.Uint64) {
            long bits = ((io.github.snower.timslite.uniffi.IndexStructValue.Uint64) value).getValue();
            return new BigInteger(Long.toUnsignedString(bits));
        }
        if (value instanceof io.github.snower.timslite.uniffi.IndexStructValue.Float32) {
            int bits = ((io.github.snower.timslite.uniffi.IndexStructValue.Float32) value).getValue();
            return Float.valueOf(Float.intBitsToFloat(bits));
        }
        if (value instanceof io.github.snower.timslite.uniffi.IndexStructValue.Float64) {
            long bits = ((io.github.snower.timslite.uniffi.IndexStructValue.Float64) value).getValue();
            return Double.valueOf(Double.longBitsToDouble(bits));
        }
        throw new IllegalStateException(
                "unexpected index struct value: " + value.getClass().getName());
    }

    private void checkNotClosed() {
        if (closed) {
            throw new IllegalStateException("CompiledIndexStruct is closed");
        }
    }

    /** Releases the native compiled-layout handle. Idempotent. */
    @Override
    public void close() {
        if (!closed) {
            closed = true;
            bridge.close();
        }
    }
}