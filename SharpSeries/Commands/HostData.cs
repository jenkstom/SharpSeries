using System.Buffers.Binary;
using SharpSeries.Encoding;
using SharpSeries.Types;

namespace SharpSeries.Commands;

/// <summary>
/// Converts .NET values to and from the byte layouts IBM i programs and APIs use for
/// their parameters (JTOpen's AS400Text, AS400Bin4, AS400PackedDecimal and
/// AS400ZonedDecimal): fixed-length text in a CCSID, big-endian binary integers, and
/// packed and zoned decimals.
/// </summary>
public static class HostData
{
    /// <summary>
    /// Encodes <paramref name="value"/> in <paramref name="ccsid"/> (37 by default), padded
    /// with blanks to <paramref name="length"/> bytes (no padding when null).
    /// </summary>
    /// <exception cref="ArgumentException">The encoded text is longer than <paramref name="length"/>.</exception>
    public static byte[] Text(string value, int? length = null, int ccsid = 37)
    {
        ArgumentNullException.ThrowIfNull(value);
        byte[] bytes = CcsidConverter.GetBytes(ccsid, value);
        if (length is not int size) return bytes;
        if (bytes.Length > size) throw new ArgumentException($"'{value}' does not fit in {size} bytes.", nameof(value));
        byte[] result = new byte[size];
        result.AsSpan().Fill(CcsidConverter.GetBytes(ccsid, " ")[0]);
        bytes.CopyTo(result, 0);
        return result;
    }

    /// <summary>
    /// Encodes an IBM i qualified object name: the object then the library, each padded
    /// to 10 characters and upper-cased (the 20-byte "qualified name" of the system APIs).
    /// </summary>
    public static byte[] QualifiedName(string name, string library, int ccsid = 37)
        => [.. Text(ObjectName(name), 10, ccsid), .. Text(ObjectName(library), 10, ccsid)];

    private static string ObjectName(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        string value = name.Trim();
        return value.StartsWith('"') ? value : value.ToUpperInvariant();
    }

    /// <summary>Decodes text in <paramref name="ccsid"/>, dropping trailing blanks and nulls.</summary>
    public static string ReadText(ReadOnlySpan<byte> data, int ccsid = 37)
        => CcsidConverter.GetString(ccsid, data).TrimEnd(' ', '\0');

    /// <summary>Decodes <paramref name="length"/> bytes of text at <paramref name="offset"/>, dropping trailing blanks.</summary>
    public static string ReadText(byte[] data, int offset, int length, int ccsid = 37)
        => ReadText(data.AsSpan(offset, length), ccsid);

    /// <summary>A 2-byte big-endian integer (BINARY(2)).</summary>
    public static byte[] Int16(short value)
    {
        byte[] result = new byte[2];
        BinaryPrimitives.WriteInt16BigEndian(result, value);
        return result;
    }

    /// <summary>A 4-byte big-endian integer (BINARY(4), the usual API integer).</summary>
    public static byte[] Int32(int value)
    {
        byte[] result = new byte[4];
        BinaryPrimitives.WriteInt32BigEndian(result, value);
        return result;
    }

    /// <summary>An 8-byte big-endian integer (BINARY(8)).</summary>
    public static byte[] Int64(long value)
    {
        byte[] result = new byte[8];
        BinaryPrimitives.WriteInt64BigEndian(result, value);
        return result;
    }

    /// <summary>Reads a BINARY(2) at <paramref name="offset"/>.</summary>
    public static short ReadInt16(ReadOnlySpan<byte> data, int offset = 0) => BinaryPrimitives.ReadInt16BigEndian(data.Slice(offset, 2));

    /// <summary>Reads a BINARY(4) at <paramref name="offset"/>.</summary>
    public static int ReadInt32(ReadOnlySpan<byte> data, int offset = 0) => BinaryPrimitives.ReadInt32BigEndian(data.Slice(offset, 4));

    /// <summary>Reads a BINARY(8) at <paramref name="offset"/>.</summary>
    public static long ReadInt64(ReadOnlySpan<byte> data, int offset = 0) => BinaryPrimitives.ReadInt64BigEndian(data.Slice(offset, 8));

    /// <summary>
    /// A packed decimal of <paramref name="precision"/> digits and <paramref name="scale"/>
    /// places (PACKED(p,s), precision / 2 + 1 bytes).
    /// </summary>
    /// <exception cref="OverflowException">The value does not fit.</exception>
    public static byte[] Packed(decimal value, int precision, int scale)
    {
        CheckDigits(precision, scale);
        byte[] result = new byte[precision / 2 + 1];
        DecimalConverter.WritePacked(value, precision, scale, result);
        return result;
    }

    /// <summary>Reads a PACKED(p,s) at <paramref name="offset"/>.</summary>
    public static decimal ReadPacked(ReadOnlySpan<byte> data, int precision, int scale, int offset = 0)
    {
        CheckDigits(precision, scale);
        return DecimalConverter.ReadPackedDecimal(data.Slice(offset, precision / 2 + 1), scale);
    }

    /// <summary>A zoned decimal of <paramref name="precision"/> digits (one byte each) and <paramref name="scale"/> places.</summary>
    /// <exception cref="OverflowException">The value does not fit.</exception>
    public static byte[] Zoned(decimal value, int precision, int scale)
    {
        CheckDigits(precision, scale);
        byte[] result = new byte[precision];
        DecimalConverter.WriteZoned(value, precision, scale, result);
        return result;
    }

    /// <summary>Reads a ZONED(p,s) at <paramref name="offset"/>.</summary>
    public static decimal ReadZoned(ReadOnlySpan<byte> data, int precision, int scale, int offset = 0)
    {
        CheckDigits(precision, scale);
        return DecimalConverter.ReadZonedDecimal(data.Slice(offset, precision), scale);
    }

    private static void CheckDigits(int precision, int scale)
    {
        if (precision is < 1 or > 63) throw new ArgumentOutOfRangeException(nameof(precision), "Precision must be 1 to 63.");
        if (scale < 0 || scale > precision) throw new ArgumentOutOfRangeException(nameof(scale), "Scale must be 0 to the precision.");
    }
}
