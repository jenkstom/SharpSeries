using System.Globalization;
using System.Numerics;

namespace SharpSeries.Types;

/// <summary>
/// An exact DECIMAL, NUMERIC or DECFLOAT value as the server sent it: an unscaled integer
/// and a scale, so values beyond .NET <see cref="decimal"/>'s 28-29 digits (DECIMAL(63),
/// DECFLOAT(34)) lose nothing. DECFLOAT's NaN and infinities are represented too.
/// Read one with <c>reader.GetFieldValue&lt;Db2Decimal&gt;(i)</c>.
/// </summary>
public readonly struct Db2Decimal : IEquatable<Db2Decimal>, IFormattable
{
    private enum Kind : byte { Finite, PositiveInfinity, NegativeInfinity, NaN }

    private readonly Kind _kind;

    /// <summary>The digits without the decimal point, signed: 12345 for -123.45 is -12345.</summary>
    public BigInteger Unscaled { get; }

    /// <summary>Digits after the decimal point; negative for a DECFLOAT with a positive exponent.</summary>
    public int Scale { get; }

    /// <summary>True for a negative value (including DECFLOAT negative zero).</summary>
    public bool IsNegative { get; }

    /// <summary>Creates the finite value <paramref name="unscaled"/> × 10^-<paramref name="scale"/>.</summary>
    /// <param name="unscaled">The digits without the decimal point; may be negative.</param>
    /// <param name="scale">Digits after the decimal point; negative to multiply by a power of ten.</param>
    /// <param name="negative">True to make the value negative, or to make zero a negative zero (DECFLOAT keeps the sign).</param>
    public Db2Decimal(BigInteger unscaled, int scale, bool negative = false)
    {
        Unscaled = negative && unscaled.Sign > 0 ? -unscaled : unscaled;
        Scale = scale;
        IsNegative = negative || unscaled.Sign < 0;
        _kind = Kind.Finite;
    }

    private Db2Decimal(Kind kind, bool negative)
    {
        _kind = kind;
        IsNegative = negative;
        Unscaled = BigInteger.Zero;
        Scale = 0;
    }

    /// <summary>DECFLOAT not-a-number.</summary>
    public static Db2Decimal NaN => new(Kind.NaN, false);
    /// <summary>DECFLOAT positive infinity.</summary>
    public static Db2Decimal PositiveInfinity => new(Kind.PositiveInfinity, false);
    /// <summary>DECFLOAT negative infinity.</summary>
    public static Db2Decimal NegativeInfinity => new(Kind.NegativeInfinity, true);

    /// <summary>True for <see cref="NaN"/>.</summary>
    public bool IsNaN => _kind == Kind.NaN;
    /// <summary>True for either infinity.</summary>
    public bool IsInfinity => _kind is Kind.PositiveInfinity or Kind.NegativeInfinity;
    /// <summary>True for an ordinary number: not NaN or an infinity.</summary>
    public bool IsFinite => _kind == Kind.Finite;

    /// <summary>
    /// The value as a .NET <see cref="decimal"/>. Digits after the decimal point that
    /// decimal cannot hold are rounded (half away from zero), as when a DECIMAL(31,30)
    /// value is read into decimal's 28 places.
    /// </summary>
    /// <exception cref="OverflowException">
    /// The integer part is beyond decimal's range (about ±7.9E28), or the value is NaN
    /// or infinite. Read it with GetString, GetDouble or
    /// GetFieldValue&lt;Db2Decimal&gt; / &lt;BigInteger&gt; instead.
    /// </exception>
    public decimal ToDecimal()
    {
        if (!IsFinite)
            throw new OverflowException($"DECFLOAT value {this} has no decimal equivalent. Read it with GetDouble, GetString or GetFieldValue<Db2Decimal>.");

        BigInteger magnitude = BigInteger.Abs(Unscaled);
        int scale = Scale;
        if (scale < 0)
        {
            magnitude *= BigInteger.Pow(10, -scale);
            scale = 0;
        }

        // Drop just enough trailing digits, rounding once from the exact value.
        for (int drop = Math.Max(0, scale - 28); drop <= scale; drop++)
        {
            BigInteger candidate = drop == 0 ? magnitude : RoundHalfAwayFromZero(magnitude, drop);
            if (candidate.GetBitLength() <= 96)
                return Build(candidate, IsNegative, scale - drop);
        }

        throw new OverflowException(
            $"The value {this} is beyond the range of a .NET decimal. Read it with GetString, GetDouble or GetFieldValue<Db2Decimal> / GetFieldValue<BigInteger>, or CAST it in the query.");
    }

    /// <summary>The value as a double (nearest; NaN and infinities carry over).</summary>
    public double ToDouble()
        => _kind switch
        {
            Kind.NaN => double.NaN,
            Kind.PositiveInfinity => double.PositiveInfinity,
            Kind.NegativeInfinity => double.NegativeInfinity,
            _ => IsNegative && Unscaled.IsZero ? -0.0 : double.Parse(ToString(), NumberStyles.Float, CultureInfo.InvariantCulture),
        };

    /// <summary>The integer value.</summary>
    /// <exception cref="InvalidCastException">The value has non-zero digits after the decimal point, or is not finite.</exception>
    public BigInteger ToBigInteger()
    {
        if (!IsFinite) throw new InvalidCastException($"{this} is not a finite number.");
        if (Scale <= 0) return Unscaled * BigInteger.Pow(10, -Scale);
        var quotient = BigInteger.DivRem(Unscaled, BigInteger.Pow(10, Scale), out var remainder);
        if (!remainder.IsZero) throw new InvalidCastException($"{this} is not a whole number.");
        return quotient;
    }

    /// <summary>The exact value in plain notation with invariant formatting, e.g. "-123.450" or "NaN".</summary>
    public override string ToString() => ToString(null, CultureInfo.InvariantCulture);

    /// <summary>The exact value in plain notation, using the decimal separator, negative sign and NaN and infinity symbols of <paramref name="formatProvider"/>.</summary>
    /// <param name="format">Ignored: the value is always written in full, never rounded.</param>
    /// <param name="formatProvider">The culture whose symbols to use; null for the current culture.</param>
    public string ToString(string? format, IFormatProvider? formatProvider)
    {
        var nf = NumberFormatInfo.GetInstance(formatProvider);
        switch (_kind)
        {
            case Kind.NaN: return nf.NaNSymbol;
            case Kind.PositiveInfinity: return nf.PositiveInfinitySymbol;
            case Kind.NegativeInfinity: return nf.NegativeInfinitySymbol;
        }

        string digits = BigInteger.Abs(Unscaled).ToString(CultureInfo.InvariantCulture);
        if (Scale < 0)
            digits += new string('0', -Scale);
        else if (Scale > 0)
        {
            if (digits.Length <= Scale) digits = new string('0', Scale - digits.Length + 1) + digits;
            digits = digits[..^Scale] + nf.NumberDecimalSeparator + digits[^Scale..];
        }
        return (IsNegative ? nf.NegativeSign : "") + digits;
    }

    /// <summary>Converts to <see cref="decimal"/>, as <see cref="ToDecimal"/> does (rounding digits it cannot hold).</summary>
    /// <exception cref="OverflowException">The value is NaN, infinite, or its integer part is out of <see cref="decimal"/>'s range.</exception>
    public static explicit operator decimal(Db2Decimal value) => value.ToDecimal();
    /// <summary>Converts to the nearest <see cref="double"/>, as <see cref="ToDouble"/> does; precision beyond about 15 digits is lost.</summary>
    public static explicit operator double(Db2Decimal value) => value.ToDouble();
    /// <summary>Converts a <see cref="decimal"/> exactly, keeping its scale.</summary>
    public static implicit operator Db2Decimal(decimal value)
    {
        int[] bits = decimal.GetBits(value);
        var magnitude = (new BigInteger((uint)bits[2]) << 64) | (new BigInteger((uint)bits[1]) << 32) | (uint)bits[0];
        return new Db2Decimal(magnitude, (bits[3] >> 16) & 0xFF, negative: (bits[3] & int.MinValue) != 0);
    }

    /// <summary>Numeric equality: 1.50 equals 1.5; NaN equals NaN here so the type can be a key.</summary>
    public bool Equals(Db2Decimal other)
    {
        if (_kind != other._kind) return false;
        if (!IsFinite) return true;
        var (a, b) = Align(this, other);
        return a == b;
    }

    /// <summary>True if <paramref name="obj"/> is a <see cref="Db2Decimal"/> equal to this one, by <see cref="Equals(Db2Decimal)"/>.</summary>
    public override bool Equals(object? obj) => obj is Db2Decimal other && Equals(other);

    /// <summary>A hash consistent with <see cref="Equals(Db2Decimal)"/>: 1.50 and 1.5 hash alike.</summary>
    public override int GetHashCode()
    {
        if (!IsFinite) return _kind.GetHashCode();
        // Normalise trailing zeros so equal values hash alike.
        BigInteger u = Unscaled;
        int s = Scale;
        while (!u.IsZero && s > int.MinValue && u % 10 == 0) { u /= 10; s--; }
        return u.IsZero ? 0 : HashCode.Combine(u, s);
    }

    /// <summary>Numeric equality, as <see cref="Equals(Db2Decimal)"/>.</summary>
    public static bool operator ==(Db2Decimal left, Db2Decimal right) => left.Equals(right);
    /// <summary>Numeric inequality, the negation of <see cref="Equals(Db2Decimal)"/>.</summary>
    public static bool operator !=(Db2Decimal left, Db2Decimal right) => !left.Equals(right);

    private static (BigInteger, BigInteger) Align(Db2Decimal x, Db2Decimal y)
    {
        int scale = Math.Max(x.Scale, y.Scale);
        return (x.Unscaled * BigInteger.Pow(10, scale - x.Scale), y.Unscaled * BigInteger.Pow(10, scale - y.Scale));
    }

    private static BigInteger RoundHalfAwayFromZero(BigInteger magnitude, int digits)
    {
        var divisor = BigInteger.Pow(10, digits);
        var quotient = BigInteger.DivRem(magnitude, divisor, out var remainder);
        return remainder * 2 >= divisor ? quotient + 1 : quotient;
    }

    private static decimal Build(BigInteger magnitude, bool negative, int scale)
    {
        byte[] bytes = magnitude.ToByteArray(isUnsigned: true, isBigEndian: false);
        Span<byte> words = stackalloc byte[12];
        bytes.AsSpan(0, Math.Min(bytes.Length, 12)).CopyTo(words);
        return new decimal(BitConverter.ToInt32(words[..4]), BitConverter.ToInt32(words[4..8]), BitConverter.ToInt32(words[8..12]),
            negative && !magnitude.IsZero, (byte)scale);
    }
}
