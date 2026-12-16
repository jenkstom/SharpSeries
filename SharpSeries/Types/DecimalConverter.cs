using System.Numerics;

namespace SharpSeries.Types;

/// <summary>
/// Reads and writes IBM i packed and zoned decimal fields exactly. The Read*Exact methods
/// return a <see cref="Db2Decimal"/> holding every digit; the decimal-returning methods
/// round digits after the decimal point that a .NET <see cref="decimal"/> cannot hold and
/// throw <see cref="OverflowException"/> only when the integer part is out of its range.
/// Invalid digit or sign nibbles throw <see cref="InvalidDataException"/>.
/// </summary>
internal static class DecimalConverter
{
    /// <summary>Parses a packed decimal into a .NET decimal (see <see cref="Db2Decimal.ToDecimal"/>).</summary>
    public static decimal ReadPackedDecimal(ReadOnlySpan<byte> source, int scale) => ReadPackedExact(source, scale).ToDecimal();

    /// <summary>Parses a zoned decimal into a .NET decimal (see <see cref="Db2Decimal.ToDecimal"/>).</summary>
    public static decimal ReadZonedDecimal(ReadOnlySpan<byte> source, int scale) => ReadZonedExact(source, scale).ToDecimal();

    /// <summary>
    /// Parses a packed decimal (COMP-3): two digits per byte, the last byte holding one
    /// digit and the sign nibble (0xB or 0xD negative; 0xA, 0xC, 0xE, 0xF positive).
    /// </summary>
    public static Db2Decimal ReadPackedExact(ReadOnlySpan<byte> source, int scale)
    {
        if (source.IsEmpty) throw new InvalidDataException("Packed decimal field is empty.");

        BigInteger value = BigInteger.Zero;
        for (int i = 0; i < source.Length; i++)
        {
            byte b = source[i];
            value = value * 10 + Digit(b >> 4, source);
            if (i < source.Length - 1)
                value = value * 10 + Digit(b & 0x0F, source);
        }

        return new Db2Decimal(value, scale, IsNegativeSign(source[^1] & 0x0F, source) && !value.IsZero);
    }

    /// <summary>
    /// Parses a zoned decimal: one digit per byte in the low nibble, the sign in the zone
    /// (high) nibble of the last byte.
    /// </summary>
    public static Db2Decimal ReadZonedExact(ReadOnlySpan<byte> source, int scale)
    {
        if (source.IsEmpty) throw new InvalidDataException("Zoned decimal field is empty.");

        BigInteger value = BigInteger.Zero;
        foreach (byte b in source)
            value = value * 10 + Digit(b & 0x0F, source);

        return new Db2Decimal(value, scale, IsNegativeSign(source[^1] >> 4, source) && !value.IsZero);
    }

    /// <summary>
    /// Writes <paramref name="value"/> as a packed decimal of <paramref name="precision"/>
    /// digits and <paramref name="scale"/> places into <paramref name="destination"/>
    /// (precision / 2 + 1 bytes). Sign nibble 0xF for positive, 0xD for negative.
    /// </summary>
    /// <exception cref="OverflowException">The value has more integer digits than the field, or more places than its scale.</exception>
    public static void WritePacked(Db2Decimal value, int precision, int scale, Span<byte> destination)
    {
        string digits = Digits(value, precision, scale);
        int bytes = precision / 2 + 1;
        if (destination.Length < bytes) throw new ArgumentException("Destination is too short for the packed decimal.", nameof(destination));
        // An even precision has a leading zero nibble so the digits fill whole bytes.
        string nibbles = (digits.Length % 2 == 0 ? "0" : "") + digits;
        for (int i = 0; i < bytes; i++)
        {
            int high = nibbles[i * 2] - '0';
            int low = i == bytes - 1 ? (value.IsNegative && !value.Unscaled.IsZero ? 0xD : 0xF) : nibbles[i * 2 + 1] - '0';
            destination[i] = (byte)((high << 4) | low);
        }
    }

    /// <summary>
    /// Writes <paramref name="value"/> as a zoned decimal of <paramref name="precision"/>
    /// bytes: EBCDIC digits 0xF0-0xF9, the last byte's zone 0xD when negative.
    /// </summary>
    public static void WriteZoned(Db2Decimal value, int precision, int scale, Span<byte> destination)
    {
        string digits = Digits(value, precision, scale);
        if (destination.Length < precision) throw new ArgumentException("Destination is too short for the zoned decimal.", nameof(destination));
        for (int i = 0; i < precision; i++)
            destination[i] = (byte)(0xF0 | (digits[i] - '0'));
        if (value.IsNegative && !value.Unscaled.IsZero)
            destination[precision - 1] = (byte)(0xD0 | (destination[precision - 1] & 0x0F));
    }

    // The value's digits at exactly `scale` places, left-padded to `precision` digits.
    private static string Digits(Db2Decimal value, int precision, int scale)
    {
        if (!value.IsFinite) throw new OverflowException($"{value} cannot be stored in a DECIMAL or NUMERIC field.");
        BigInteger magnitude = BigInteger.Abs(value.Unscaled);
        if (value.Scale <= scale)
            magnitude *= BigInteger.Pow(10, scale - value.Scale);
        else
        {
            magnitude = BigInteger.DivRem(magnitude, BigInteger.Pow(10, value.Scale - scale), out var dropped);
            if (!dropped.IsZero)
                throw new OverflowException($"{value} has more than the {scale} decimal places the parameter allows.");
        }
        string digits = magnitude.ToString(System.Globalization.CultureInfo.InvariantCulture);
        if (digits.Length > precision)
            throw new OverflowException($"{value} does not fit DECIMAL({precision},{scale}).");
        return digits.PadLeft(precision, '0');
    }

    private static int Digit(int nibble, ReadOnlySpan<byte> source)
        => nibble <= 9 ? nibble : throw new InvalidDataException($"Invalid decimal digit 0x{nibble:X} in {Convert.ToHexString(source)}.");

    private static bool IsNegativeSign(int nibble, ReadOnlySpan<byte> source) => nibble switch
    {
        0xB or 0xD => true,
        0xA or 0xC or 0xE or 0xF => false,
        _ => throw new InvalidDataException($"Invalid decimal sign 0x{nibble:X} in {Convert.ToHexString(source)}."),
    };

    /// <summary>
    /// Builds a decimal from an unscaled integer and a scale (value × 10^-scale), rounding
    /// places a decimal cannot hold (see <see cref="Db2Decimal.ToDecimal"/>).
    /// </summary>
    internal static decimal ToDecimal(BigInteger unscaled, bool negative, int scale)
        => new Db2Decimal(unscaled, scale, negative).ToDecimal();
}
