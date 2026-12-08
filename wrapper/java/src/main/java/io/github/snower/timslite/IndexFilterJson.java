package io.github.snower.timslite;

import io.github.snower.timslite.errors.InvalidDataException;
import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;

/**
 * Serializes a Java index-filter value graph into the JSON document consumed by
 * the native parser.
 *
 * <p>This helper is an implementation detail of {@link Dataset#compileIndexFilter(Map)}.
 * It validates JSON compatibility, detects cycles, preserves integer exactness
 * and keeps floating point token shape so the native parser can distinguish
 * integer and floating point operands.</p>
 */
final class IndexFilterJson {
    private static final BigInteger I64_MIN = BigInteger.valueOf(Long.MIN_VALUE);
    private static final BigInteger U64_MAX = new BigInteger("18446744073709551615");
    private static final int MAX_CONTAINER_DEPTH = 128;

    private IndexFilterJson() {
    }

    static String toJson(Map<String, ?> filter) {
        if (filter == null) {
            throw invalid("$", "index filter must not be null");
        }
        Set<Object> visiting = Collections.newSetFromMap(new IdentityHashMap<Object, Boolean>());
        StringBuilder out = new StringBuilder();
        writeObject(filter, "$", 1, visiting, out);
        return out.toString();
    }

    private static void writeObject(Map<?, ?> object, String path, int depth,
                                    Set<Object> visiting, StringBuilder out) {
        enter(object, path, depth, visiting);
        out.append('{');
        boolean first = true;
        for (Map.Entry<?, ?> entry : object.entrySet()) {
            Object key = entry.getKey();
            if (!(key instanceof String)) {
                throw invalid(path, "object key must be a String");
            }
            String keyString = (String) key;
            String childPath = path.equals("$") ? "$." + keyString : path + "." + keyString;
            if (!first) {
                out.append(',');
            }
            first = false;
            writeString(keyString, out);
            out.append(':');
            writeValue(entry.getValue(), childPath, depth + 1, visiting, out);
        }
        out.append('}');
        leave(object, visiting);
    }

    private static void writeCollection(Collection<?> values, String path, int depth,
                                        Set<Object> visiting, StringBuilder out) {
        enter(values, path, depth, visiting);
        out.append('[');
        int index = 0;
        for (Object value : values) {
            if (index > 0) {
                out.append(',');
            }
            writeValue(value, path + "[" + index + "]", depth + 1, visiting, out);
            index++;
        }
        out.append(']');
        leave(values, visiting);
    }

    private static void writeArray(Object array, String path, int depth,
                                   Set<Object> visiting, StringBuilder out) {
        enter(array, path, depth, visiting);
        out.append('[');
        int length = Array.getLength(array);
        for (int index = 0; index < length; index++) {
            if (index > 0) {
                out.append(',');
            }
            writeValue(Array.get(array, index), path + "[" + index + "]", depth + 1, visiting, out);
        }
        out.append(']');
        leave(array, visiting);
    }

    private static void writeValue(Object value, String path, int depth,
                                   Set<Object> visiting, StringBuilder out) {
        if (value == null) {
            throw invalid(path, "null values are not supported");
        }
        if (value instanceof Map) {
            writeObject((Map<?, ?>) value, path, depth, visiting, out);
            return;
        }
        if (value instanceof Collection) {
            writeCollection((Collection<?>) value, path, depth, visiting, out);
            return;
        }
        if (value.getClass().isArray()) {
            writeArray(value, path, depth, visiting, out);
            return;
        }
        if (value instanceof BigInteger) {
            writeBigInteger((BigInteger) value, path, out);
            return;
        }
        if (value instanceof BigDecimal) {
            writeBigDecimal((BigDecimal) value, out);
            return;
        }
        if (value instanceof Byte || value instanceof Short
                || value instanceof Integer || value instanceof Long) {
            out.append(value.toString());
            return;
        }
        if (value instanceof Float) {
            float number = (Float) value;
            if (Float.isNaN(number) || Float.isInfinite(number)) {
                throw invalid(path, "non-finite floating point value");
            }
            out.append(Float.toString(number));
            return;
        }
        if (value instanceof Double) {
            double number = (Double) value;
            if (Double.isNaN(number) || Double.isInfinite(number)) {
                throw invalid(path, "non-finite floating point value");
            }
            out.append(Double.toString(number));
            return;
        }
        throw invalid(path, "unsupported value type " + value.getClass().getName());
    }

    private static void writeBigInteger(BigInteger value, String path, StringBuilder out) {
        if (value.compareTo(I64_MIN) < 0 || value.compareTo(U64_MAX) > 0) {
            throw invalid(path, "integer value " + value + " out of range");
        }
        out.append(value.toString());
    }

    private static void writeBigDecimal(BigDecimal value, StringBuilder out) {
        // BigDecimal is a decimal floating value; keep a floating token shape
        // even when the value is integral so the native parser reports F64.
        String token = value.toString();
        if (token.indexOf('.') < 0 && token.indexOf('e') < 0 && token.indexOf('E') < 0) {
            token = token + ".0";
        }
        out.append(token);
    }

    private static void enter(Object container, String path, int depth, Set<Object> visiting) {
        if (depth > MAX_CONTAINER_DEPTH) {
            throw invalid(path, "maximum nesting depth " + MAX_CONTAINER_DEPTH + " exceeded");
        }
        if (!visiting.add(container)) {
            throw invalid(path, "cyclic index filter value");
        }
    }

    private static void leave(Object container, Set<Object> visiting) {
        visiting.remove(container);
    }

    private static void writeString(String value, StringBuilder out) {
        out.append('"');
        for (int index = 0; index < value.length(); index++) {
            char ch = value.charAt(index);
            switch (ch) {
                case '"':
                    out.append("\\\"");
                    break;
                case '\\':
                    out.append("\\\\");
                    break;
                case '\b':
                    out.append("\\b");
                    break;
                case '\f':
                    out.append("\\f");
                    break;
                case '\n':
                    out.append("\\n");
                    break;
                case '\r':
                    out.append("\\r");
                    break;
                case '\t':
                    out.append("\\t");
                    break;
                default:
                    if (ch < 0x20) {
                        out.append("\\u");
                        String hex = Integer.toHexString(ch);
                        for (int pad = hex.length(); pad < 4; pad++) {
                            out.append('0');
                        }
                        out.append(hex);
                    } else {
                        out.append(ch);
                    }
            }
        }
        out.append('"');
    }

    private static InvalidDataException invalid(String path, String message) {
        return new InvalidDataException(
                "invalid index filter at " + path + ": " + message);
    }
}