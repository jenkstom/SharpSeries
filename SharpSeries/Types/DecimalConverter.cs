using System.Numerics;

namespace SharpSeries.Types;

/// <summary>
/// Decodes IBM i packed and zoned decimal fields exactly. Values that do not fit a
/// .NET <see cref="decimal"/> (more than 28-29 significant digits, or a scale above 28)
/// throw <see cref="OverflowException"/> instead of coming back wrong, and invalid digit
/// or sign nibbles throw <see cref="InvalidDataException"/>.
/// </summary>
public static class DecimalConverter
{
    /// <summary>
    /// Parses a packed decimal (COMP-3): two digits per byte, the last byte holding one
    /// digit and the sign nibble (0xB or 0xD negative; 0xA, 0xC, 0xE, 0xF positive).
    /// </summary>
    public static decimal ReadPackedDecimal(ReadOnlySpan<byte> source, int scale)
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

        return ToDecimal(value, IsNegativeSign(source[^1] & 0x0F, source), scale);
    }

    /// <summary>
    /// Parses a zoned decimal: one digit per byte in the low nibble, the sign in the zone
    /// (high) nibble of the last byte.
    /// </summary>
    public static decimal ReadZonedDecimal(ReadOnlySpan<byte> source, int scale)
    {
        if (source.IsEmpty) throw new InvalidDataException("Zoned decimal field is empty.");

        BigInteger value = BigInteger.Zero;
        foreach (byte b in source)
            value = value * 10 + Digit(b & 0x0F, source);

        return ToDecimal(value, IsNegativeSign(source[^1] >> 4, source), scale);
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
    /// Builds an exact decimal from an unscaled integer and a scale (value × 10^-scale).
    /// </summary>
    internal static decimal ToDecimal(BigInteger unscaled, bool negative, int scale)
    {
        if (scale < 0)
        {
            unscaled *= BigInteger.Pow(10, -scale);
            scale = 0;
        }

        // decimal holds 96 bits with a scale of at most 28. Drop trailing zeros that only
        // pad the scale; anything still out of range cannot be represented exactly.
        while ((scale > 28 || unscaled.GetBitLength() > 96) && scale > 0 && unscaled % 10 == 0)
        {
            unscaled /= 10;
            scale--;
        }

        if (scale > 28 || unscaled.GetBitLength() > 96)
            throw new OverflowException(
                $"The value {(negative ? "-" : "")}{unscaled}E-{scale} does not fit a .NET decimal. CAST it to VARCHAR, DOUBLE or a smaller DECIMAL in the query.");

        byte[] bytes = unscaled.ToByteArray(isUnsigned: true, isBigEndian: false);
        Span<byte> words = stackalloc byte[12];
        bytes.AsSpan(0, Math.Min(bytes.Length, 12)).CopyTo(words);
        int lo = BitConverter.ToInt32(words[..4]);
        int mid = BitConverter.ToInt32(words[4..8]);
        int hi = BitConverter.ToInt32(words[8..12]);
        return new decimal(lo, mid, hi, negative && !unscaled.IsZero, (byte)scale);
    }
}
