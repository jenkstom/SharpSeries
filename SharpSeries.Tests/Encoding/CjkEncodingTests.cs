using System.Data;
using System.Security.Cryptography;
using System.Text;
using SharpSeries.Data;
using SharpSeries.Encoding;
using SharpSeries.HostServer;

namespace SharpSeries.Tests.Encoding;

/// <summary>
/// Mixed (SBCS + DBCS between SO 0x0E and SI 0x0F) and double-byte EBCDIC CCSIDs.
/// The byte vectors were produced by JTOpen 21.0.7 (ConvTable.stringToByteArray).
/// </summary>
public class CjkEncodingTests
{
    private static byte[] Hex(string hex) => Convert.FromHexString(hex);

    [Theory]
    [InlineData(930, "日本語", "0E4562456648E70F")]
    [InlineData(939, "日本語", "0E4562456648E70F")]
    [InlineData(1399, "日本語", "0E4562456648E70F")]
    [InlineData(5026, "日本", "0E456245660F")]
    [InlineData(5035, "日本", "0E456245660F")]
    [InlineData(930, "ｱｲｳ", "818283")]        // 930: half-width Katakana in the SBCS half
    [InlineData(939, "ｱｲｳ", "596263")]        // 939: Latin SBCS half, Katakana elsewhere
    [InlineData(930, "A日b", "C10E45620F63")]
    [InlineData(939, "A日b", "C10E45620F82")]
    [InlineData(939, "€", "E1")]
    [InlineData(1399, "か゚", "0EECB50F")]  // combining sequence -> one DBCS code
    [InlineData(935, "中文", "0E5BCF57C30F")]
    [InlineData(935, "‾", "A1")]            // overline is single-byte first in 935/1388
    [InlineData(1388, "中文", "0E5BCF57C30F")]
    [InlineData(937, "繁體中文", "0E648E68754C844CC50F")]
    [InlineData(1371, "繁體中文", "0E648E68754C844CC50F")]
    [InlineData(933, "한국어", "0ED0658A82B4E10F")]
    [InlineData(1364, "한국어", "0ED0658A82B4E10F")]
    [InlineData(300, "日本", "45624566")]
    [InlineData(4396, "日本", "45624566")]
    [InlineData(834, "한국", "D0658A82")]
    [InlineData(835, "繁體", "648E6875")]
    [InlineData(837, "中文", "5BCF57C3")]
    [InlineData(4933, "中文", "5BCF57C3")]
    [InlineData(1027, "abc", "818283")]
    [InlineData(5123, "€", "E1")]
    public void EncodesAndDecodesLikeJtOpen(int ccsid, string text, string hex)
    {
        Assert.Equal(hex, Convert.ToHexString(CcsidConverter.GetBytes(ccsid, text)));
        Assert.Equal(text, CcsidConverter.GetString(ccsid, Hex(hex)));
    }

    [Theory]
    [InlineData(1390, "ｱ日本\uD840\uDC0B", "810E45624566B3420F")] // not in JTOpen: 930's SBCS + 1399's DBCS
    [InlineData(943, "日本", "93FA967B")]                          // ASCII mixed, via .NET code page 932
    public void OtherCompositions(int ccsid, string text, string hex)
    {
        Assert.Equal(hex, Convert.ToHexString(CcsidConverter.GetBytes(ccsid, text)));
        Assert.Equal(text, CcsidConverter.GetString(ccsid, Hex(hex)));
    }

    [Theory]
    [InlineData(1399, "0EB3420F", "𠀋")]       // DBCS code -> surrogate pair
    [InlineData(16684, "B342", "𠀋")]
    [InlineData(1371, "0EFDBF0F", "𠨬︀")] // DBCS code -> three UTF-16 units
    public void MultiUnitMappingsRoundTrip(int ccsid, string hex, string text)
    {
        Assert.Equal(text, CcsidConverter.GetString(ccsid, Hex(hex)));
        Assert.Equal(hex, Convert.ToHexString(CcsidConverter.GetBytes(ccsid, text)));
    }

    [Theory]
    [InlineData(939, "한국어", "3F3F3F")]       // unmappable in mixed SBCS mode: 0x3F
    [InlineData(1399, "𠮷", "3F")]    // unmapped surrogate pair: one substitute
    [InlineData(300, "한", "FEFE")]             // unmappable in DBCS: 0xFEFE
    [InlineData(16684, "𠮷", "FEFE")]
    [InlineData(1027, "𠮷", "3F3F")]  // single-byte: one 0x3F per UTF-16 unit
    public void UnmappableCharactersBecomeTheSubstitutionCharacter(int ccsid, string text, string hex)
    {
        Assert.Equal(hex, Convert.ToHexString(CcsidConverter.GetBytes(ccsid, text)));
    }

    [Fact]
    public void ShiftOutAndShiftInSwitchModesWhenDecoding()
    {
        // A, SO, 日, SI, b, SO, 本, SI
        Assert.Equal("A日b本", CcsidConverter.GetString(939, Hex("C10E45620F820E45660F")));
        // An unterminated shift-out is accepted; half a DBCS character becomes U+FFFD.
        Assert.Equal("日�", CcsidConverter.GetString(939, Hex("0E456245")));
        Assert.Equal("�", CcsidConverter.GetString(300, Hex("45")));
    }

    [Fact]
    public void DecoderKeepsStateAcrossBuffers()
    {
        byte[] bytes = Hex("C10E4562456648E70F82");
        var decoder = CcsidConverter.GetEncoding(939).GetDecoder();
        var sb = new StringBuilder();
        var chars = new char[16];
        foreach (byte b in bytes) // one byte at a time: splits SO runs and DBCS pairs
        {
            int n = decoder.GetChars(new[] { b }, 0, 1, chars, 0, flush: false);
            sb.Append(chars, 0, n);
        }
        sb.Append(chars, 0, decoder.GetChars(Array.Empty<byte>(), 0, 0, chars, 0, flush: true));
        Assert.Equal("A日本語b", sb.ToString());
    }

    [Fact]
    public void EncoderKeepsStateAcrossBuffers()
    {
        const string text = "A日𠀋か゚b";
        var encoder = CcsidConverter.GetEncoding(1399).GetEncoder();
        var bytes = new List<byte>();
        var buffer = new byte[32];
        for (int i = 0; i < text.Length; i++) // one UTF-16 unit at a time: splits the pair and the sequence
        {
            int n = encoder.GetBytes(text.ToCharArray(i, 1), 0, 1, buffer, 0, flush: i == text.Length - 1);
            bytes.AddRange(buffer.Take(n));
        }
        Assert.Equal(CcsidConverter.GetBytes(1399, text), bytes.ToArray());
        Assert.Equal("C10E4562B342ECB50F82", Convert.ToHexString(bytes.ToArray()));
    }

    [Fact]
    public void CountsMatchConversions()
    {
        var encoding = CcsidConverter.GetEncoding(939);
        Assert.Equal(8, encoding.GetByteCount("日本語"));
        Assert.Equal(3, encoding.GetCharCount(Hex("0E4562456648E70F")));
        Assert.True(encoding.GetMaxByteCount(3) >= 8);
        Assert.False(encoding.IsSingleByte);
    }

    [Theory]
    [InlineData(939, "A日本語", 6, "A日", "C10E45620F")]        // A日本 needs 7 (with its SI)
    [InlineData(939, "A日本語", 8, "A日本", "C10E456245660F")]  // 8 would split 語 or drop SI
    [InlineData(939, "A日本語", 9, "A日本語", "C10E4562456648E70F")]
    [InlineData(939, "日", 3, "", "")]                         // SO + DBCS + SI needs 4
    [InlineData(300, "日本", 3, "日", "4562")]                 // never half a DBCS character
    [InlineData(1399, "𠀋日", 5, "𠀋", "0EB3420F")]
    public void TruncationCutsBetweenCharacters(int ccsid, string text, int max, string kept, string hex)
    {
        byte[] bytes = CcsidConverter.GetBytes(ccsid, text, max, out int chars);
        Assert.Equal(hex, Convert.ToHexString(bytes));
        Assert.Equal(kept.Length, chars);
        Assert.True(bytes.Length <= max);
    }

    [Fact]
    public void MixedCharParameterIsSizedInBytesAndLosesOnlyTrailingBlanks()
    {
        // CHAR(6) CCSID 939: "日本 " is 7 bytes (0E 4562 4566 0F 40); the blank goes.
        var marker = new ColumnDef { Type = 453, Length = 6, Ccsid = 939 };
        var set = ParameterEncoder.Encode(new[] { Io("日本 ") }, new List<ColumnDef> { marker });
        Assert.Equal("0E456245660F", Convert.ToHexString(set.Data.AsSpan(22, 6)));

        // "A日" is 5 bytes: padded with the single-byte blank 0x40.
        set = ParameterEncoder.Encode(new[] { Io("A日") }, new List<ColumnDef> { marker });
        Assert.Equal("C10E45620F40", Convert.ToHexString(set.Data.AsSpan(22, 6)));

        // "日本語" is 8 bytes: not silently truncated.
        Assert.Throws<ArgumentException>(() => ParameterEncoder.Encode(new[] { Io("日本語") }, new List<ColumnDef> { marker }));
    }

    [Fact]
    public void GraphicParameterIsPaddedWithTheDoubleByteBlank()
    {
        // GRAPHIC(3) CCSID 300: 6 bytes, padded with 0x4040.
        var marker = new ColumnDef { Type = 469, Length = 6, Ccsid = 300 };
        var set = ParameterEncoder.Encode(new[] { Io("日") }, new List<ColumnDef> { marker });
        Assert.Equal("456240404040", Convert.ToHexString(set.Data.AsSpan(22, 6)));
    }

    private static Db2Parameter Io(string value) => new() { Value = value, Direction = ParameterDirection.InputOutput };

    // Fingerprints of JTOpen's conversions of every character and every code, made by
    // tools/CjkTableGen/JtOpenFingerprint.java (which documents the text format).
    [Theory]
    [InlineData(930, 'm', "61d3955f3f3786052a8894d0adbff7df2462b3f82aa654a751a79205fbd712c2")]
    [InlineData(933, 'm', "05cb245893f4ca1d81d30371554e910002fe473289c9c0e80188c8840bef13f9")]
    [InlineData(935, 'm', "76d048c6e97c423598ebce3205a9cfa4e0e654e34608fe8d4d392b877079fb55")]
    [InlineData(937, 'm', "199098a773e942af595bec856595096008db095a322af33057f77e6fceaa13e7")]
    [InlineData(939, 'm', "4f46f24181281e599e7f027d5df8abb67546ee80dc2c840160d8017f8af3bef5")]
    [InlineData(1364, 'm', "05cb245893f4ca1d81d30371554e910002fe473289c9c0e80188c8840bef13f9")]
    [InlineData(1371, 'm', "7b5439f23031d548dde886d9a962eea96942eeeda3f06feccba36c16053f15fd")]
    [InlineData(1388, 'm', "01e20e12e5cf76048acfdc923f4aa74d6f2ad3257e172137fb0de13e7d5a7a08")]
    [InlineData(1399, 'm', "cfd94bc8f2d3749c0bf177d8e5bade6aea984dcd804093ac2ba6989ce3862546")]
    [InlineData(5026, 'm', "61d3955f3f3786052a8894d0adbff7df2462b3f82aa654a751a79205fbd712c2")]
    [InlineData(5035, 'm', "4f46f24181281e599e7f027d5df8abb67546ee80dc2c840160d8017f8af3bef5")]
    [InlineData(300, 'd', "1d8f44fa628de52e0ed9dad12f5fc8151e7aa6342a83e8430c04fb87532ae615")]
    [InlineData(834, 'd', "325845ba9fff6ab33431b591200d87beb3cbe81deec855a790a09caef48c2659")]
    [InlineData(835, 'd', "5ef002b0c00c676474ca37e4647592368bdc31db82ac8bf6c8aca73eee9dd351")]
    [InlineData(837, 'd', "ee1e9054dc7905aad9df9fa3146dae39aed393458857447d1fff67cd0087cd4b")]
    [InlineData(4396, 'd', "1d8f44fa628de52e0ed9dad12f5fc8151e7aa6342a83e8430c04fb87532ae615")]
    [InlineData(4930, 'd', "325845ba9fff6ab33431b591200d87beb3cbe81deec855a790a09caef48c2659")]
    [InlineData(4933, 'd', "ee1e9054dc7905aad9df9fa3146dae39aed393458857447d1fff67cd0087cd4b")]
    [InlineData(16684, 'd', "45f749e26bfe78ad5ad01514f23ee778ead1b0dd62ec14dd1df21308923d8c63")]
    [InlineData(1027, 's', "a2a0c2be04546aa3831a11eaa25b3bbcad63a9b0423999896c5030966e2fe8c8")]
    [InlineData(5123, 's', "d9da275921ee79973cd85599ba5619893a5f0b5ed14ca582c81394d13e8d0806")]
    [InlineData(13121, 's', "0425968b6c8a9ce770a42fd6e6585cdc67d7a1905f08618d4aa9b54d05d0af7d")]
    [InlineData(13124, 's', "d2e0b415c63bdc80b8446acd4ceee8e6867cb67594e727c71cf2781dbb31fcaf")]
    [InlineData(836, 's', "d2e0b415c63bdc80b8446acd4ceee8e6867cb67594e727c71cf2781dbb31fcaf")]
    [InlineData(291, 's', "09063bf51e1a82cb954d8510806b1d9b47a4f28790de91e06148147e493d7090")]
    public void EveryConversionMatchesJtOpen(int ccsid, char kind, string sha256)
    {
        var encoding = CcsidConverter.GetEncoding(ccsid);
        var text = new StringBuilder();
        var inputs = new List<string>();
        for (int c = 0; c < 0x10000; c++)
            if (c is < 0xD800 or > 0xDFFF) inputs.Add(((char)c).ToString());
        for (int code = 0; code < (kind == 's' ? 0x100 : 0x10000); code++)
        {
            byte[] b = kind switch
            {
                'm' => new byte[] { 0x0E, (byte)(code >> 8), (byte)code, 0x0F },
                'd' => new byte[] { (byte)(code >> 8), (byte)code },
                _ => new byte[] { (byte)code },
            };
            string s = encoding.GetString(b);
            text.Append("D ").Append(HexOf(b)).Append(' ').Append(HexOf(s)).Append('\n');
            if (s.Length > 1) inputs.Add(s);
        }
        inputs.AddRange(new[] { "A日b", "𠮷", "𐀀", "�", "\u001A" });
        foreach (string s in inputs)
            text.Append("E ").Append(HexOf(s)).Append(' ').Append(HexOf(encoding.GetBytes(s))).Append('\n');

        byte[] hash = SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(text.ToString()));
        Assert.Equal(sha256, Convert.ToHexString(hash).ToLowerInvariant());
    }

    private static string HexOf(byte[] b) => b.Length == 0 ? "-" : Convert.ToHexString(b);

    private static string HexOf(string s) => s.Length == 0 ? "-" : string.Concat(s.Select(c => ((int)c).ToString("X4")));
}
