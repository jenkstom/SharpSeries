using SharpSeries.Types;
using SharpSeries.Encoding;
using SharpSeries.HostServer;

namespace SharpSeries.Tests.Types;

/// <summary>
/// Cell bytes here were captured from a V7R5 system answering
/// SELECT CAST(... AS type) FROM SYSIBM.SYSDUMMY1, with the type code, length, CCSID,
/// scale and precision its data format reported.
/// </summary>
public class ColumnDecoderTests
{
    private static ColumnDef Col(int type, int length, int ccsid = 0, int scale = 0, int precision = 0)
        => new() { Name = "C", Type = type, Length = length, Ccsid = ccsid, Scale = scale, Precision = precision };

    private static object Decode(ColumnDef col, string hex) => ColumnDecoder.Decode(col, Convert.FromHexString(hex));

    [Fact]
    public void FloatingPointIsIeeeBigEndian()
    {
        Assert.Equal(1.5d, Decode(Col(480, 8, precision: 53), "3FF8000000000000"));
        object real = Decode(Col(480, 4, precision: 24), "40200000");
        Assert.IsType<float>(real);
        Assert.Equal(2.5f, real);
        Assert.Equal(typeof(float), ColumnDecoder.FieldType(Col(480, 4)));
    }

    [Fact]
    public void GraphicTypesAreUtf16WithCharacterCounts()
    {
        // VARGRAPHIC(10) CCSID 1200: the prefix counts characters, not bytes.
        Assert.Equal("ab", Decode(Col(464, 22, 1200), "00020061006240404040404040404040404040404040"));
        // GRAPHIC(4) CCSID 13488, blank padded.
        Assert.Equal("cd", Decode(Col(468, 8, 13488), "0063006400200020"));
    }

    [Fact]
    public void Utf8VarcharPrefixCountsBytes()
    {
        Assert.Equal("üé€", Decode(Col(448, 12, 1208), "0007C3BCC3A9E282AC404040"));
    }

    [Fact]
    public void VarcharKeepsTrailingBlanksButCharIsTrimmed()
    {
        Assert.Equal("v ", Decode(Col(448, 7, 37), "0002A540404040"));
        Assert.Equal("v", Decode(Col(452, 3, 37), "A54040"));
    }

    [Fact]
    public void BinaryTypesComeBackAsBytes()
    {
        Assert.Equal(new byte[] { 1, 2 }, Decode(Col(912, 2, 65535), "0102"));
        Assert.Equal(new byte[] { 3, 4 }, Decode(Col(908, 6, 65535), "000203044040"));
        // CHAR(3) FOR BIT DATA: CCSID 65535 means bytes, not text.
        Assert.Equal(new byte[] { 0xA7, 0xA8, 0x40 }, Decode(Col(452, 3, 65535), "A7A840"));
        Assert.Equal(typeof(byte[]), ColumnDecoder.FieldType(Col(452, 3, 65535)));
        Assert.Equal("CHAR FOR BIT DATA", ColumnDecoder.TypeName(Col(452, 3, 65535)));
    }

    [Fact]
    public void NationalEbcdicCharactersDecode()
    {
        Assert.Equal("£x", Decode(Col(452, 2, 285), "5BA7"));
    }

    [Fact]
    public void LargeDecimalsAreExact()
    {
        Assert.Equal(12345678901234567890123.45m, Decode(Col(484, 13, scale: 2, precision: 25), "1234567890123456789012345F"));
        Assert.Equal(-1234567890123456789012345.678m,
            Decode(Col(488, 28, scale: 3, precision: 28), "F1F2F3F4F5F6F7F8F9F0F1F2F3F4F5F6F7F8F9F0F1F2F3F4F5F6F7D8"));
        Assert.Equal(-12.5m, Decode(Col(484, 3, scale: 1, precision: 5), "00125D"));
    }

    [Theory]
    [InlineData("22300000000000A50000000000000000", 16, "1.25")]
    [InlineData("A2200000000000010000000000000000", 16, "-0.000001")]
    [InlineData("A20580000000000014D2E7078A395BCF000000000000000000000000000000000000", 34, "-123456789.0123456789")]
    [InlineData("22080000000000000E3F546878FD51A1000000000000000000000000000000000000", 34, "987654321987654321")]
    public void DecFloatDecodesDenselyPackedDecimal(string hex, int precision, string expected)
    {
        int length = hex.Length / 2;
        Assert.Equal(decimal.Parse(expected, System.Globalization.CultureInfo.InvariantCulture), Decode(Col(996, length, precision: precision), hex));
    }

    [Fact]
    public void DecFloatOutsideDecimalRangeThrows()
    {
        // 9.999999999999999E384
        Assert.Throws<OverflowException>(() => Decode(Col(996, 16, precision: 16), "77FCFF3FCFF3FCFF0000000000000000"));
    }

    [Fact]
    public void EveryDpdDecletDecodesToItsValue()
    {
        // Encode with the IEEE 754 DPD rules, then check the decoder returns the same number.
        for (int n = 0; n < 1000; n++)
            Assert.Equal(n, DecFloatConverter.DecodeDeclet(EncodeDeclet(n)));
    }

    private static int EncodeDeclet(int n)
    {
        int d2 = n / 100, d1 = n / 10 % 10, d0 = n % 10;
        int a = d2 >> 2 & 1, b = d2 >> 1 & 1, c = d2 & 1, d = d1 >> 2 & 1, e = d1 >> 1 & 1, f = d1 & 1, g = d0 >> 2 & 1, h = d0 >> 1 & 1, i = d0 & 1;
        int Bits(params int[] x) => x.Aggregate(0, (acc, bit) => acc << 1 | bit);
        return (d2 > 7, d1 > 7, d0 > 7) switch
        {
            (false, false, false) => Bits(a, b, c, d, e, f, 0, g, h, i),
            (false, false, true) => Bits(a, b, c, d, e, f, 1, 0, 0, i),
            (false, true, false) => Bits(a, b, c, g, h, f, 1, 0, 1, i),
            (true, false, false) => Bits(g, h, c, d, e, f, 1, 1, 0, i),
            (true, true, false) => Bits(g, h, c, 0, 0, f, 1, 1, 1, i),
            (true, false, true) => Bits(d, e, c, 0, 1, f, 1, 1, 1, i),
            (false, true, true) => Bits(a, b, c, 1, 0, f, 1, 1, 1, i),
            (true, true, true) => Bits(0, 0, c, 1, 1, f, 1, 1, 1, i),
        };
    }

    [Fact]
    public void IntegersAndBoolean()
    {
        Assert.Equal((short)7, Decode(Col(500, 2), "0007"));
        Assert.Equal(1L, Decode(Col(492, 8), "0000000000000001"));
        Assert.Equal(-2, Decode(Col(497, 4), "FFFFFFFE"));
        Assert.Equal(false, Decode(Col(2436, 1), "F0"));
        Assert.Equal(true, Decode(Col(2436, 1), "F1"));
    }

    [Fact]
    public void DateTimeTypes()
    {
        byte[] Ebcdic(string s) => CcsidConverter.GetBytes(37, s);
        Assert.Equal(new DateTime(2026, 12, 14), ColumnDecoder.Decode(Col(384, 10, 37), Ebcdic("2026-12-14")));
        Assert.Equal(new TimeSpan(14, 5, 48), ColumnDecoder.Decode(Col(388, 8, 37), Ebcdic("14.05.48")));
        Assert.Equal(new DateTime(2026, 12, 14, 14, 5, 48).AddTicks(1177900),
            ColumnDecoder.Decode(Col(392, 26, 37), Ebcdic("2026-12-14-14.05.48.117790")));
    }

    [Fact]
    public void MalformedVaryingLengthThrows()
    {
        Assert.Throws<InvalidDataException>(() => Decode(Col(448, 4, 37), "0009C1C2"));
    }

    [Fact]
    public void UnknownTypesSayHowToCastInsteadOfReturningText()
    {
        var ex = Assert.Throws<NotSupportedException>(() => Decode(Col(1234, 4, 37), "C1C2C3C4"));
        Assert.Contains("CAST", ex.Message);
    }

    [Fact]
    public void InlineLobsCarryAFourByteLength()
    {
        Assert.Equal(new byte[] { 1, 2 }, Decode(Col(405, 8, 65535), "0000000201020000"));
        Assert.Equal("AB", Decode(Col(409, 8, 37), "00000002C1C20000"));
        Assert.Equal("AB", Decode(Col(413, 12, 1200), "00000002004100420000"+"0000"));
        Assert.Equal("<a/>", Decode(Col(989, 8, 1208), "000000043C612F3E"));
    }

    [Fact]
    public void InlineLobLengthBeyondTheFieldIsRejected()
    {
        Assert.Throws<InvalidDataException>(() => Decode(Col(409, 6, 37), "00000009C1C2"));
    }

    [Fact]
    public void LocatorsAreReadThroughTheGivenReader()
    {
        var col = Col(964, 4, 37);
        int seen = 0;
        object value = ColumnDecoder.Decode(col, Convert.FromHexString("0000002A"), locator => { seen = locator; return new byte[] { 0xC8, 0xC9 }; });
        Assert.Equal(42, seen);
        Assert.Equal("HI", value);
        Assert.Throws<NotSupportedException>(() => Decode(col, "0000002A"));
    }

    [Fact]
    public void LargeDecimalsDecodeExactly()
    {
        var col = Col(485, 16, 0);
        col.Precision = 31;
        string nines = new string('9', 31) + "F";
        Assert.Throws<OverflowException>(() => Decode(col, nines));
        Assert.Equal(new string('9', 31), ColumnDecoder.DecodeExactDecimal(col, Convert.FromHexString(nines)).ToString());
    }
}
