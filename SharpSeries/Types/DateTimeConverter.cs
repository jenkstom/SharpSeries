using System.Globalization;
using SharpSeries.Encoding;

namespace SharpSeries.Types;

/// <summary>
/// Decodes IBM i DATE, TIME and TIMESTAMP fields, which arrive as character strings.
/// Parsing never depends on the current culture, and a value that cannot be parsed
/// throws <see cref="FormatException"/> instead of becoming <see cref="DateTime.MinValue"/>.
/// </summary>
/// <remarks>
/// The connection asks the server for ISO dates (yyyy-mm-dd) and ISO times (hh.mm.ss).
/// USA, EUR and JIS layouts are also accepted. Two-digit-year formats (*MDY, *DMY, *YMD,
/// *JUL) are refused: the century cannot be known.
/// </remarks>
internal static class DateTimeConverter
{
    private static readonly string[] DateFormats = { "yyyy-MM-dd", "MM/dd/yyyy", "dd.MM.yyyy" };

    private static readonly string[] TimeFormats = { "HH.mm.ss", "HH:mm:ss", "hh:mm tt" };

    /// <summary>Parses a DATE field ('yyyy-mm-dd', or USA / EUR layouts).</summary>
    public static DateTime ReadDate(ReadOnlySpan<byte> source, int ccsid)
    {
        string text = CcsidConverter.GetString(ccsid, source).Trim();
        if (DateTime.TryParseExact(text, DateFormats, CultureInfo.InvariantCulture, DateTimeStyles.None, out var date))
            return date;
        throw new FormatException($"'{text}' is not a DATE in a four-digit-year format (ISO, USA, EUR or JIS).");
    }

    /// <summary>Parses a TIME field ('hh.mm.ss', 'hh:mm:ss' or USA 'hh:mm AM').</summary>
    public static TimeSpan ReadTime(ReadOnlySpan<byte> source, int ccsid)
    {
        string text = CcsidConverter.GetString(ccsid, source).Trim();
        if (DateTime.TryParseExact(text, TimeFormats, CultureInfo.InvariantCulture, DateTimeStyles.None, out var time))
            return time.TimeOfDay;
        if (text is "24.00.00" or "24:00:00")
            return TimeSpan.FromHours(24);
        throw new FormatException($"'{text}' is not a TIME value.");
    }

    /// <summary>
    /// Parses a TIMESTAMP field: 'yyyy-mm-dd-hh.mm.ss' with 0 to 12 fractional digits.
    /// Digits beyond .NET's 100-nanosecond resolution are truncated.
    /// </summary>
    public static DateTime ReadTimestamp(ReadOnlySpan<byte> source, int ccsid)
    {
        string text = CcsidConverter.GetString(ccsid, source).Trim();

        // yyyy-MM-dd-HH.mm.ss[.ffffffffffff]; also accept a space or 'T' and colons.
        string fraction = "";
        string main = text;
        if (text.Length > 19)
        {
            if (text[19] != '.' || text.Length == 20)
                throw new FormatException($"'{text}' is not a TIMESTAMP value.");
            main = text[..19];
            fraction = text[20..];
        }

        if (fraction.Length > 12 || !fraction.All(char.IsAsciiDigit) ||
            !DateTime.TryParseExact(main, new[] { "yyyy-MM-dd-HH.mm.ss", "yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd'T'HH:mm:ss", "yyyy-MM-dd HH.mm.ss" },
                CultureInfo.InvariantCulture, DateTimeStyles.None, out var dt))
        {
            throw new FormatException($"'{text}' is not a TIMESTAMP value.");
        }

        long ticks = fraction.Length == 0 ? 0 : long.Parse(fraction.PadRight(7, '0')[..7], CultureInfo.InvariantCulture);
        return dt.AddTicks(ticks);
    }
}
