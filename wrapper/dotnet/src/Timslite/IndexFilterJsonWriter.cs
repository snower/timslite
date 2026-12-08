using System;
using System.Collections;
using System.Collections.Generic;
using System.Globalization;
using System.Numerics;
using System.Text;

namespace Timslite;

/// <summary>
/// Serializes a <c>IReadOnlyDictionary&lt;string, object?&gt;</c> index filter into the exact
/// JSON shape accepted by the native filter parser.
/// </summary>
/// <remarks>
/// Integral values keep their exact <see cref="long"/>/<see cref="ulong"/> representation and
/// floating values keep a floating token (for example <c>5.0</c>, never <c>5</c>). Invalid value
/// types, non-finite numbers, out-of-range integers, duplicate keys, reference cycles and
/// excessive nesting are rejected with the offending path.
/// </remarks>
internal static class IndexFilterJsonWriter
{
    /// <summary>Maximum transport container depth; semantic limits are checked by the core.</summary>
    internal const int MaxDepth = 128;

    public static string Serialize(IReadOnlyDictionary<string, object?> filter)
    {
        if (filter is null)
        {
            throw new ArgumentNullException(nameof(filter));
        }

        var builder = new StringBuilder();
        var visiting = new HashSet<object>(ReferenceEqualityComparer.Instance);
        WriteObject(builder, filter, "$", 1, visiting);
        return builder.ToString();
    }

    private static void WriteObject(
        StringBuilder builder,
        IEnumerable<KeyValuePair<string, object?>> filter,
        string path,
        int depth,
        HashSet<object> visiting
    )
    {
        if (depth > MaxDepth)
        {
            throw Invalid(path, $"maximum nesting depth {MaxDepth} exceeded");
        }
        if (!visiting.Add(filter))
        {
            throw Invalid(path, "reference cycle detected");
        }

        builder.Append('{');
        var keys = new HashSet<string>(StringComparer.Ordinal);
        bool first = true;
        foreach (var entry in filter)
        {
            string key = entry.Key;
            if (!keys.Add(key))
            {
                throw Invalid(JoinPath(path, key), "duplicate key");
            }

            if (!first)
            {
                builder.Append(',');
            }
            first = false;
            AppendJsonString(builder, key);
            builder.Append(':');
            WriteValue(builder, entry.Value, JoinPath(path, key), depth, visiting);
        }
        builder.Append('}');

        visiting.Remove(filter);
    }

    private static void WriteArray(
        StringBuilder builder,
        IEnumerable items,
        string path,
        int depth,
        HashSet<object> visiting
    )
    {
        if (depth > MaxDepth)
        {
            throw Invalid(path, $"maximum nesting depth {MaxDepth} exceeded");
        }
        if (!visiting.Add(items))
        {
            throw Invalid(path, "reference cycle detected");
        }

        builder.Append('[');
        bool first = true;
        int index = 0;
        foreach (object? item in items)
        {
            if (!first)
            {
                builder.Append(',');
            }
            first = false;
            WriteValue(builder, item, $"{path}[{index}]", depth, visiting);
            index++;
        }
        builder.Append(']');

        visiting.Remove(items);
    }

    private static void WriteValue(
        StringBuilder builder,
        object? value,
        string path,
        int parentDepth,
        HashSet<object> visiting
    )
    {
        switch (value)
        {
            case null:
                throw Invalid(path, "null is not a supported index filter value");
            case IReadOnlyDictionary<string, object?> dictionary:
                WriteObject(builder, dictionary, path, parentDepth + 1, visiting);
                return;
            case IDictionary<string, object?> dictionary:
                WriteObject(builder, dictionary, path, parentDepth + 1, visiting);
                return;
            case string:
            case char:
                throw Invalid(
                    path,
                    $"unsupported index filter value type '{value.GetType().Name}'"
                );
            case IEnumerable items:
                WriteArray(builder, items, path, parentDepth + 1, visiting);
                return;
        }

        if (TryWriteBigInteger(builder, value, path))
        {
            return;
        }
        if (TryWriteInteger(builder, value))
        {
            return;
        }
        if (TryWriteFloat(builder, value, path))
        {
            return;
        }

        throw Invalid(path, $"unsupported index filter value type '{value.GetType().Name}'");
    }

    private static bool TryWriteBigInteger(StringBuilder builder, object value, string path)
    {
        if (value is not BigInteger number)
        {
            return false;
        }
        if (number.Sign < 0)
        {
            if (number < long.MinValue)
            {
                throw Invalid(path, "integer is below the i64 range");
            }
            builder.Append(((long)number).ToString(CultureInfo.InvariantCulture));
        }
        else
        {
            if (number > ulong.MaxValue)
            {
                throw Invalid(path, "integer is above the u64 range");
            }
            builder.Append(((ulong)number).ToString(CultureInfo.InvariantCulture));
        }
        return true;
    }

    private static bool TryWriteInteger(StringBuilder builder, object value)
    {
        switch (value)
        {
            case sbyte number:
                builder.Append(number.ToString(CultureInfo.InvariantCulture));
                return true;
            case short number:
                builder.Append(number.ToString(CultureInfo.InvariantCulture));
                return true;
            case int number:
                builder.Append(number.ToString(CultureInfo.InvariantCulture));
                return true;
            case long number:
                builder.Append(number.ToString(CultureInfo.InvariantCulture));
                return true;
            case byte number:
                builder.Append(number.ToString(CultureInfo.InvariantCulture));
                return true;
            case ushort number:
                builder.Append(number.ToString(CultureInfo.InvariantCulture));
                return true;
            case uint number:
                builder.Append(number.ToString(CultureInfo.InvariantCulture));
                return true;
            case ulong number:
                builder.Append(number.ToString(CultureInfo.InvariantCulture));
                return true;
        }
        return false;
    }

    private static bool TryWriteFloat(StringBuilder builder, object value, string path)
    {
        switch (value)
        {
            case float number:
                if (!float.IsFinite(number))
                {
                    throw Invalid(path, "non-finite floating point value");
                }
                AppendFloatToken(builder, number.ToString("R", CultureInfo.InvariantCulture));
                return true;
            case double number:
                if (!double.IsFinite(number))
                {
                    throw Invalid(path, "non-finite floating point value");
                }
                AppendFloatToken(builder, number.ToString("R", CultureInfo.InvariantCulture));
                return true;
            case decimal number:
                AppendFloatToken(builder, number.ToString(CultureInfo.InvariantCulture));
                return true;
        }
        return false;
    }

    private static void AppendFloatToken(StringBuilder builder, string text)
    {
        // Preserve the floating token shape even for integral values: 5 -> 5.0.
        bool hasFractionOrExponent =
            text.Contains('.', StringComparison.Ordinal)
            || text.Contains('e', StringComparison.Ordinal)
            || text.Contains('E', StringComparison.Ordinal);
        builder.Append(hasFractionOrExponent ? text : text + ".0");
    }

    private static void AppendJsonString(StringBuilder builder, string value)
    {
        builder.Append('"');
        foreach (char c in value)
        {
            switch (c)
            {
                case '"':
                    builder.Append("\\\"");
                    break;
                case '\\':
                    builder.Append("\\\\");
                    break;
                case '\b':
                    builder.Append("\\b");
                    break;
                case '\f':
                    builder.Append("\\f");
                    break;
                case '\n':
                    builder.Append("\\n");
                    break;
                case '\r':
                    builder.Append("\\r");
                    break;
                case '\t':
                    builder.Append("\\t");
                    break;
                default:
                    if (c < 0x20)
                    {
                        builder.Append("\\u");
                        builder.Append(((int)c).ToString("x4", CultureInfo.InvariantCulture));
                    }
                    else
                    {
                        builder.Append(c);
                    }
                    break;
            }
        }
        builder.Append('"');
    }

    private static string JoinPath(string parent, string key)
    {
        if (parent == "$")
        {
            return "$." + key;
        }
        return parent + "." + key;
    }

    private static ArgumentException Invalid(string path, string message)
    {
        return new ArgumentException($"invalid index filter at '{path}': {message}", "indexFilter");
    }
}
