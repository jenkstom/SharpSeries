using System.Buffers.Binary;
using SharpSeries.HostServer;

namespace SharpSeries.Tests.HostServer;

/// <summary>
/// Data format parsing against describe replies captured from a V7R5 system for the
/// same query, with the server asked for the original (default), extended (0x3821 = F1)
/// and super extended (F2) formats. All three must describe the same columns.
/// </summary>
public class DataFormatParserTests
{
    // SELECT TABLE_NAME, COLUMN_NAME AS "Mixed Case Col", ORDINAL_POSITION AS POS,
    //   CAST(1.5 AS DECIMAL(9,2)) AS DEC_COL, CURRENT DATE AS TODAY,
    //   CAST('x' AS VARCHAR(32000)) AS BIGVC, CAST(NULL AS INTEGER) AS NULLCOL FROM QSYS2.SYSCOLUMNS ...
    private const string OriginalFormatReply =
        "0000030C0000E00400000000000000010014280088020000000000000001180318030000000000000000018838050000" +
        "000000077E1D003601C00082008000000025F000010000000000000A0025E3C1C2D3C56DD5C1D4C50000000000000000" +
        "000000000000000000000000003601C00082008000000025F000010000000000000E0025D489A7858440C381A28540C3" +
        "969300000000000000000000000000000000003601F00004000000090000F00001000000000000030025D7D6E2000000" +
        "000000000000000000000000000000000000000000000000003601E40005000200090000F00000000000000000070025" +
        "C4C5C36DC3D6D3000000000000000000000000000000000000000000000000360180000A000A00000025F00000000000" +
        "000000050025E3D6C4C1E800000000000000000000000000000000000000000000000000003601C87D027D0000000025" +
        "F00000000000000000050025C2C9C7E5C300000000000000000000000000000000000000000000000000003601F10004" +
        "000000090000F00000000000000000070025D5E4D3D3C3D6D30000000000000000000000000000000000000000000000" +
        "0000015C381100000007E00000000000F0F32000000000800000005100000000F0F32000000000D10000005700000000" +
        "F0F00400000001280000002600000000F0F00400000000000000000000000000F0F00400000000000000000000000000" +
        "F0F00400000000000000000000000000F0F004000000000000000000000000000000000C3900C4C2C9D3C6C90000000E" +
        "3901D8C1C4C2C9C6D3C40000001239020025E3C1C2D3C56DD5C1D4C50000000A3904D8E2E8E2000000103905E2E8E2C3" +
        "D6D3E4D4D5E20000000B3906D8E2E8E2F20000000C3900C4C2C9D3C6D30000000E3901D8C1C4C2C9C6D3C40000001839" +
        "0200257FD489A7858440C381A28540C396937F0000000A3904D8E2E8E2000000103905E2E8E2C3D6D3E4D4D5E2000000" +
        "0B3906D8E2E8E2F20000000B39020025D7D6E2000000103905E2E8E2C3D6D3E4D4D5E20000000B3906D8E2E8E2F20000" +
        "000E9999B057926BBE62C000";

    private const string ExtendedFormatReply =
        "0000035A0000E0040000000000000001001428008802000000000000000118031803000000000000000001D6380C0000" +
        "0000000000070000000000007E1D004001C000000082008000000025F0000100000000000000000000000000000A0025" +
        "E3C1C2D3C56DD5C1D4C50000000000000000000000000000000000000000004001C000000082008000000025F0000100" +
        "000000000000000000000000000E0025D489A7858440C381A28540C39693000000000000000000000000000000000040" +
        "01F000000004000000090000F000010000000000000000000000000000030025D7D6E200000000000000000000000000" +
        "0000000000000000000000000000004001E400000005000200090000F000000000000000000000000000000000070025" +
        "C4C5C36DC3D6D30000000000000000000000000000000000000000000000004001800000000A000A00000025F0000000" +
        "00000000000000000000000000050025E3D6C4C1E8000000000000000000000000000000000000000000000000000040" +
        "01C800007D027D0000000025F000000000000000000000000000000000050025C2C9C7E5C30000000000000000000000" +
        "0000000000000000000000000000004001F100000004000000090000F000000000000000000000000000000000070025" +
        "D5E4D3D3C3D6D300000000000000000000000000000000000000000000000000015C381100000007E00000000000F0F3" +
        "2000000000800000005100000000F0F32000000000D10000005700000000F0F00400000001280000002600000000F0F0" +
        "0400000000000000000000000000F0F00400000000000000000000000000F0F00400000000000000000000000000F0F0" +
        "04000000000000000000000000000000000C3900C4C2C9D3C6C90000000E3901D8C1C4C2C9C6D3C40000001239020025" +
        "E3C1C2D3C56DD5C1D4C50000000A3904D8E2E8E2000000103905E2E8E2C3D6D3E4D4D5E20000000B3906D8E2E8E2F200" +
        "00000C3900C4C2C9D3C6D30000000E3901D8C1C4C2C9C6D3C400000018390200257FD489A7858440C381A28540C39693" +
        "7F0000000A3904D8E2E8E2000000103905E2E8E2C3D6D3E4D4D5E20000000B3906D8E2E8E2F20000000B39020025D7D6" +
        "E2000000103905E2E8E2C3D6D3E4D4D5E20000000B3906D8E2E8E2F20000000E9999B057926BBE62C000";

    private const string SuperExtendedFormatReply =
        "000003550000E0040000000000000001001428008802000000000000000118031803000000000000000001D138120000" +
        "0000000000070502010000007E1D003001C000000082008000000025F000010000000000000000000000000000000000" +
        "0150000000120000000000000000003001C000000082008000000025F000010000000000000000000000000000000000" +
        "0132000000160000000000000000003001F000000004000000090000F000010000000000000000000000000000000000" +
        "01180000000B0000000000000000003001E400000005000200090000F000000000000000000000000000000000000000" +
        "00F30000000F0000000000000000003001800000000A000A00000025F000000000000000000000000000000000000000" +
        "00D20000000D0000000000000000003001C800007D027D0000000025F000000000000000000000000000000000000000" +
        "00AF0000000D0000000000000000003001F100000004000000090000F000000000000000000000000000000000000000" +
        "008C0000000F00000000000000000000001238400025E3C1C2D3C56DD5C1D4C50000001638400025D489A7858440C381" +
        "A28540C396930000000B38400025D7D6E20000000F38400025C4C5C36DC3D6D30000000D38400025E3D6C4C1E8000000" +
        "0D38400025C2C9C7E5C30000000F38400025D5E4D3D3C3D6D30000015C381100000007E00000000000F0F32000000000" +
        "800000005100000000F0F32000000000D10000005700000000F0F00400000001280000002600000000F0F00400000000" +
        "000000000000000000F0F00400000000000000000000000000F0F00400000000000000000000000000F0F00400000000" +
        "0000000000000000000000000C3900C4C2C9D3C6C90000000E3901D8C1C4C2C9C6D3C40000001239020025E3C1C2D3C5" +
        "6DD5C1D4C50000000A3904D8E2E8E2000000103905E2E8E2C3D6D3E4D4D5E20000000B3906D8E2E8E2F20000000C3900" +
        "C4C2C9D3C6D30000000E3901D8C1C4C2C9C6D3C400000018390200257FD489A7858440C381A28540C396937F0000000A" +
        "3904D8E2E8E2000000103905E2E8E2C3D6D3E4D4D5E20000000B3906D8E2E8E2F20000000B39020025D7D6E200000010" +
        "3905E2E8E2C3D6D3E4D4D5E20000000B3906D8E2E8E2F20000000E9999B057926BBE62C000";

    // Reply to the connect-time Set SQL Attributes request, with the server attributes (0x3804).
    private const string ServerAttributesReply =
        "000000A20000E004000000000000000100142800810000000000000000001F801F800000000000000000007A38040000" +
        "000500000002000000000001000100000000F000250000C5D5E45CC8C5E740404040404040404040404040404040F2F9" +
        "F2F4E5F7D9F5D4F0F0F0F1F5E2F7F8F6F5F1C1F04040404040404040404040404040404040404040D8E9C4C1E2D6C9D5" +
        "C9E3D8E4E2C5D94040404040F0F4F6F8F8F1";

    private static QueryResult Parse(string hex)
    {
        var result = new QueryResult();
        QueryExecutor.ParseFormatAndResults(Convert.FromHexString(hex), result);
        return result;
    }

    private static readonly string[] ExpectedNames = { "TABLE_NAME", "Mixed Case Col", "POS", "DEC_COL", "TODAY", "BIGVC", "NULLCOL" };

    [Theory]
    [InlineData(OriginalFormatReply, 0x3805)]
    [InlineData(ExtendedFormatReply, 0x380C)]
    [InlineData(SuperExtendedFormatReply, 0x3812)]
    public void EveryFormatYieldsTheColumnNames(string hex, int formatCodePoint)
    {
        Assert.Equal(formatCodePoint, FindCodePoint(hex, formatCodePoint)); // the capture really is that format
        Assert.Equal(ExpectedNames, Parse(hex).Columns.Select(c => c.Name));
    }

    private static int FindCodePoint(string hex, int codePoint)
    {
        byte[] reply = Convert.FromHexString(hex);
        for (int offset = 40; offset + 6 <= reply.Length;)
        {
            int ll = BinaryPrimitives.ReadInt32BigEndian(reply.AsSpan(offset, 4));
            if (BinaryPrimitives.ReadUInt16BigEndian(reply.AsSpan(offset + 4, 2)) == codePoint) return codePoint;
            offset += ll;
        }
        return -1;
    }

    [Theory]
    [InlineData(ExtendedFormatReply)]
    [InlineData(SuperExtendedFormatReply)]
    public void ExtendedFormatsDescribeTheSameColumnsAsTheOriginal(string hex)
    {
        var expected = Parse(OriginalFormatReply);
        var actual = Parse(hex);
        Assert.Equal(expected.RowSize, actual.RowSize);
        Assert.Equal(
            expected.Columns.Select(c => (c.Name, c.Type, c.Length, c.Scale, c.Precision, c.Ccsid)),
            actual.Columns.Select(c => (c.Name, c.Type, c.Length, c.Scale, c.Precision, c.Ccsid)));
    }

    [Fact]
    public void OriginalFormatTypesMatchTheQuery()
    {
        var cols = Parse(OriginalFormatReply).Columns;
        Assert.Equal(new[] { 448, 448, 496, 484, 384, 456, 496 }, cols.Select(c => c.Type & ~1));
        Assert.Equal((9, 2), (cols[3].Precision, cols[3].Scale));
    }

    [Theory]
    [InlineData(OriginalFormatReply)]
    [InlineData(ExtendedFormatReply)]
    [InlineData(SuperExtendedFormatReply)]
    public void TruncatedFormatIsAnErrorNotFewerColumns(string hex)
    {
        byte[] reply = Convert.FromHexString(hex);
        int offset = 40;
        // Find the format block and cut the reply inside it, fixing up its LL to match.
        while (true)
        {
            int ll = BinaryPrimitives.ReadInt32BigEndian(reply.AsSpan(offset, 4));
            int cp = BinaryPrimitives.ReadUInt16BigEndian(reply.AsSpan(offset + 4, 2));
            if (cp is 0x3805 or 0x380C or 0x3812)
            {
                int cut = ll / 2;
                byte[] truncated = reply.AsSpan(0, offset + cut).ToArray();
                BinaryPrimitives.WriteInt32BigEndian(truncated.AsSpan(offset, 4), cut);
                BinaryPrimitives.WriteInt32BigEndian(truncated.AsSpan(0, 4), truncated.Length);
                Assert.Throws<InvalidDataException>(() => QueryExecutor.ParseFormatAndResults(truncated, new QueryResult()));
                return;
            }
            offset += ll;
        }
    }

    [Fact]
    public void ParameterOverrunningTheReplyIsAnError()
    {
        byte[] reply = Convert.FromHexString(OriginalFormatReply);
        byte[] truncated = reply.AsSpan(0, reply.Length - 10).ToArray();
        Assert.Throws<InvalidDataException>(() => QueryExecutor.ParseFormatAndResults(truncated, new QueryResult()));
    }

    private static byte[] ResultData(int rowCount, int declaredRows, int rowSize = 4)
    {
        // Original result data (0x3806) of one INTEGER column, 2-byte indicators.
        int body = 14 + rowCount * 2 + rowCount * rowSize;
        byte[] reply = new byte[40 + 6 + body];
        BinaryPrimitives.WriteInt32BigEndian(reply.AsSpan(0, 4), reply.Length);
        BinaryPrimitives.WriteInt32BigEndian(reply.AsSpan(40, 4), 6 + body);
        BinaryPrimitives.WriteUInt16BigEndian(reply.AsSpan(44, 2), 0x3806);
        BinaryPrimitives.WriteInt32BigEndian(reply.AsSpan(50, 4), declaredRows);
        BinaryPrimitives.WriteUInt16BigEndian(reply.AsSpan(54, 2), 1);
        BinaryPrimitives.WriteUInt16BigEndian(reply.AsSpan(56, 2), 2);
        BinaryPrimitives.WriteUInt16BigEndian(reply.AsSpan(58, 2), (ushort)rowSize);
        for (int i = 0; i < rowCount; i++)
            BinaryPrimitives.WriteInt32BigEndian(reply.AsSpan(60 + rowCount * 2 + i * rowSize, 4), i + 1);
        return reply;
    }

    [Fact]
    public void ResultDataRowsAreRead()
    {
        var result = new QueryResult();
        QueryExecutor.ParseFormatAndResults(ResultData(3, 3), result);
        Assert.Equal(new[] { 1, 2, 3 }, result.Rows.Select(r => BinaryPrimitives.ReadInt32BigEndian(r)));
        Assert.Equal(3, result.NullIndicators.Count);
    }

    [Fact]
    public void ResultDataClaimingMoreRowsThanItHoldsIsAnError()
    {
        Assert.Throws<InvalidDataException>(() => QueryExecutor.ParseFormatAndResults(ResultData(3, 4), new QueryResult()));
    }

    [Fact]
    public void ServerJobIdentifierIsReadFromTheServerAttributes()
    {
        string? job = HostServerConnectionManager.ParseServerJobIdentifier(Convert.FromHexString(ServerAttributesReply));
        Assert.NotNull(job);
        Assert.Equal(26, job!.Length);
        Assert.StartsWith("QZDASOINITQUSER     ", job);
        Assert.Matches("^[0-9]{6}$", job.Substring(20));
    }

    [Fact]
    public void ServerReleaseAndDatabaseAreReadFromTheServerAttributes()
    {
        var attributes = HostServerConnectionManager.ParseServerAttributes(Convert.FromHexString(ServerAttributesReply));
        Assert.NotNull(attributes);
        Assert.Equal("V7R5M0", attributes!.Release);
        Assert.StartsWith("V7R5M0", attributes.FunctionalLevel);
        Assert.Matches("^[A-Z0-9]{1,18}$", attributes.RelationalDatabaseName);
    }

    [Fact]
    public void ReplyWithoutServerAttributesHasNoJobIdentifier()
    {
        Assert.Null(HostServerConnectionManager.ParseServerJobIdentifier(Convert.FromHexString(OriginalFormatReply)));
    }

    [Theory]
    [InlineData(0x3806)]
    [InlineData(0x380E)]
    public void EmptyResultDataParameterMeansNoRows(int codePoint)
    {
        byte[] reply = new byte[46];
        BinaryPrimitives.WriteInt32BigEndian(reply.AsSpan(0, 4), reply.Length);
        BinaryPrimitives.WriteInt32BigEndian(reply.AsSpan(40, 4), 6);
        BinaryPrimitives.WriteUInt16BigEndian(reply.AsSpan(44, 2), (ushort)codePoint);
        var result = new QueryResult();
        QueryExecutor.ParseFormatAndResults(reply, result);
        Assert.Empty(result.Rows);
    }
}
