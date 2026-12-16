using System.Numerics;

namespace SharpSeries.Types;

/// <summary>
/// Decodes DECFLOAT values: IEEE 754 decimal64 (DECFLOAT(16)) and decimal128
/// (DECFLOAT(34)) in densely packed decimal (DPD) encoding, big-endian.
/// </summary>
internal static class DecFloatConverter
{
    /// <summary>
    /// Decodes an 8-byte decimal64 or 16-byte decimal128 into a <see cref="decimal"/>,
    /// rounding places decimal cannot hold. NaN, infinity and values whose integer part is
    /// outside decimal's range throw <see cref="OverflowException"/>; <see cref="ReadExact"/>
    /// returns those faithfully.
    /// </summary>
    public static decimal Read(ReadOnlySpan<byte> source) => ReadExact(source).ToDecimal();

    /// <summary>Decodes an 8-byte decimal64 or 16-byte decimal128 exactly, including NaN and infinities.</summary>
    public static Db2Decimal ReadExact(ReadOnlySpan<byte> source)
    {
        var (exponentContinuationBits, bias) = source.Length switch
        {
            8 => (8, 398),
            16 => (12, 6176),
            _ => throw new InvalidDataException($"DECFLOAT field must be 8 or 16 bytes, not {source.Length}."),
        };

#if NET
        var bits = new BigInteger(source, isUnsigned: true, isBigEndian: true);
#else
        byte[] le = new byte[source.Length + 1]; // a trailing zero keeps it positive
        for (int i = 0; i < source.Length; i++) le[i] = source[source.Length - 1 - i];
        var bits = new BigInteger(le);
#endif
        int totalBits = source.Length * 8;
        int coefficientBits = totalBits - 6 - exponentContinuationBits;

        bool negative = (source[0] & 0x80) != 0;
        int combination = (source[0] >> 2) & 0x1F;
        if (combination == 0x1E)
            return negative ? Db2Decimal.NegativeInfinity : Db2Decimal.PositiveInfinity;
        if (combination == 0x1F)
            return Db2Decimal.NaN;

        int exponentHigh, mostSignificantDigit;
        if ((combination & 0x18) == 0x18)
        {
            exponentHigh = (combination >> 1) & 0x3;
            mostSignificantDigit = 8 + (combination & 0x1);
        }
        else
        {
            exponentHigh = combination >> 3;
            mostSignificantDigit = combination & 0x7;
        }

        int exponentContinuation = (int)((bits >> coefficientBits) & ((BigInteger.One << exponentContinuationBits) - 1));
        int exponent = ((exponentHigh << exponentContinuationBits) | exponentContinuation) - bias;

        BigInteger coefficient = mostSignificantDigit;
        for (int shift = coefficientBits - 10; shift >= 0; shift -= 10)
            coefficient = coefficient * 1000 + DecodeDeclet((int)((bits >> shift) & 0x3FF));

        return new Db2Decimal(coefficient, -exponent, negative);
    }

    /// <summary>Decodes one 10-bit DPD declet into a number from 0 to 999.</summary>
    internal static int DecodeDeclet(int d)
    {
        int Bit(int n) => (d >> n) & 1;
        int abc = (d >> 7) & 7, def = (d >> 4) & 7, ghi = d & 7;
        int c = Bit(7), f = Bit(4), i = Bit(0);

        if (Bit(3) == 0) return abc * 100 + def * 10 + ghi;

        int d2, d1, d0;
        switch ((d >> 1) & 3) // bits w x
        {
            case 0: d2 = abc; d1 = def; d0 = 8 + i; break;
            case 1: d2 = abc; d1 = 8 + f; d0 = (Bit(6) << 2) | (Bit(5) << 1) | i; break;
            case 2: d2 = 8 + c; d1 = def; d0 = (Bit(9) << 2) | (Bit(8) << 1) | i; break;
            default:
                switch ((d >> 5) & 3) // bits s t
                {
                    case 0: d2 = 8 + c; d1 = 8 + f; d0 = (Bit(9) << 2) | (Bit(8) << 1) | i; break;
                    case 1: d2 = 8 + c; d1 = (Bit(9) << 2) | (Bit(8) << 1) | f; d0 = 8 + i; break;
                    case 2: d2 = abc; d1 = 8 + f; d0 = 8 + i; break;
                    default: d2 = 8 + c; d1 = 8 + f; d0 = 8 + i; break;
                }
                break;
        }
        return d2 * 100 + d1 * 10 + d0;
    }
}
