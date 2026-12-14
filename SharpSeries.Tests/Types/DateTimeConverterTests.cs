using SharpSeries.Types;

namespace SharpSeries.Tests.Types;

public class DateTimeConverterTests
{
    [Fact]
    public void ParseIsoDateFromEbcdic()
    {
        // "2023-10-15" (EBCDIC)
        var ebcdicBytes = SharpSeries.Encoding.CcsidConverter.GetBytes(37, "2023-10-15");
        
        var date = DateTimeConverter.ReadDate(ebcdicBytes, 37);
        
        Assert.Equal(new DateTime(2023, 10, 15), date);
    }

    [Fact]
    public void ParseNativeTimestamp()
    {
        // "2023-10-15-12.30.45.123456" 
        var ebcdicBytes = SharpSeries.Encoding.CcsidConverter.GetBytes(37, "2023-10-15-12.30.45.123456");
        
        var dt = DateTimeConverter.ReadTimestamp(ebcdicBytes, 37);
        
        Assert.Equal(2023, dt.Year);
        Assert.Equal(10, dt.Month);
        Assert.Equal(15, dt.Day);
        Assert.Equal(12, dt.Hour);
        Assert.Equal(30, dt.Minute);
        Assert.Equal(45, dt.Second);
        // Note: Milliseconds are truncated by DateTime.TryParse depending on format strings, but testing base parse
    }

    [Fact]
    public void ParsingDoesNotDependOnTheCurrentCulture()
    {
        var saved = System.Globalization.CultureInfo.CurrentCulture;
        try
        {
            // Under th-TH (Buddhist calendar) 2026 used to become the year 1483.
            System.Globalization.CultureInfo.CurrentCulture = new System.Globalization.CultureInfo("th-TH");
            var bytes = SharpSeries.Encoding.CcsidConverter.GetBytes(37, "2026-12-14");
            Assert.Equal(new DateTime(2026, 12, 14), DateTimeConverter.ReadDate(bytes, 37));
        }
        finally
        {
            System.Globalization.CultureInfo.CurrentCulture = saved;
        }
    }

    [Theory]
    [InlineData("12/14/26")]   // *MDY: century unknown
    [InlineData("2026-13-01")] // no month 13
    [InlineData("garbage")]
    public void UnreadableDatesThrowInsteadOfReturningMinValue(string text)
    {
        var bytes = SharpSeries.Encoding.CcsidConverter.GetBytes(37, text);
        Assert.Throws<FormatException>(() => DateTimeConverter.ReadDate(bytes, 37));
    }

    [Theory]
    [InlineData("12/14/2026")] // USA
    [InlineData("14.12.2026")] // EUR
    public void FourDigitYearLayoutsAreAccepted(string text)
    {
        var bytes = SharpSeries.Encoding.CcsidConverter.GetBytes(37, text);
        Assert.Equal(new DateTime(2026, 12, 14), DateTimeConverter.ReadDate(bytes, 37));
    }

    [Theory]
    [InlineData("2026-02-03-04.05.06", 0)]
    [InlineData("2026-02-03-04.05.06.123456", 1234560)]
    [InlineData("2026-02-03-04.05.06.123456789012", 1234567)] // TIMESTAMP(12): truncated to 100 ns
    public void TimestampFractionsKeepFullPrecision(string text, long fractionTicks)
    {
        var bytes = SharpSeries.Encoding.CcsidConverter.GetBytes(37, text);
        Assert.Equal(new DateTime(2026, 2, 3, 4, 5, 6).AddTicks(fractionTicks), DateTimeConverter.ReadTimestamp(bytes, 37));
    }

    [Theory]
    [InlineData("13.14.15")]
    [InlineData("13:14:15")]
    [InlineData("01:14 PM")]
    public void TimeFormats(string text)
    {
        var bytes = SharpSeries.Encoding.CcsidConverter.GetBytes(37, text);
        var expected = text.EndsWith("PM") ? new TimeSpan(13, 14, 0) : new TimeSpan(13, 14, 15);
        Assert.Equal(expected, DateTimeConverter.ReadTime(bytes, 37));
    }
}
