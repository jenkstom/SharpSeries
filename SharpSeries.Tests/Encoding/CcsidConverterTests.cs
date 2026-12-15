using SharpSeries.Encoding;

namespace SharpSeries.Tests.Encoding;

public class CcsidConverterTests
{
    [Fact]
    public void CanConvertEbcdicToCSharpString()
    {
        // 0xC8 0xC5 0xD3 0xD3 0xD6 is "HELLO" in EBCDIC (CCSID 37)
        byte[] ebcdicBytes = new byte[] { 0xC8, 0xC5, 0xD3, 0xD3, 0xD6, 0x40, 0x40 }; // HELLO (with spaces)
        
        var result = CcsidConverter.GetString(37, ebcdicBytes);
        
        Assert.Equal("HELLO  ", result);
    }
    
    [Fact]
    public void CanConvertCSharpStringToEbcdic()
    {
        var result = CcsidConverter.GetBytes(37, "123");
        
        // '1' = 0xF1, '2' = 0xF2, '3' = 0xF3
        Assert.Equal(new byte[] { 0xF1, 0xF2, 0xF3 }, result);
    }

    [Theory]
    [InlineData(273, "Grüße")]  // Germany
    [InlineData(277, "Ærø")]    // Denmark / Norway
    [InlineData(278, "Åäö")]    // Finland / Sweden
    [InlineData(280, "Città")]  // Italy
    [InlineData(284, "Señor")]  // Spain
    [InlineData(285, "£10")]    // United Kingdom
    [InlineData(297, "Ça été")] // France
    [InlineData(1141, "€ und ß")]
    [InlineData(1208, "üé€ 日本")]
    [InlineData(1200, "üé€ 日本")]
    [InlineData(13488, "üé€ 日本")]
    public void NationalAndUnicodeCcsidsRoundTrip(int ccsid, string text)
    {
        Assert.Equal(text, CcsidConverter.GetString(ccsid, CcsidConverter.GetBytes(ccsid, text)));
    }

    [Fact]
    public void UkPoundSignUsesTheUkCodePoint()
    {
        // In CCSID 285 0x5B is '£'; in CCSID 37 it is '$'.
        Assert.Equal(new byte[] { 0x5B }, CcsidConverter.GetBytes(285, "£"));
    }

    [Fact]
    public void Utf16IsBigEndian()
    {
        Assert.Equal(new byte[] { 0x00, 0x61 }, CcsidConverter.GetBytes(13488, "a"));
    }

    [Theory]
    [InlineData(65535)] // binary data
    [InlineData(1385)]  // not supported (no JTOpen table or .NET code page)
    public void UnsupportedCcsidsThrowNotSupported(int ccsid)
    {
        Assert.Throws<NotSupportedException>(() => CcsidConverter.GetEncoding(ccsid));
    }
}
