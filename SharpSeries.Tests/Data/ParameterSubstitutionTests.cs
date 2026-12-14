using System.Data;
using System.Data.Common;
using System.Globalization;
using SharpSeries.Data;
using SharpSeries.Encoding;
using SharpSeries.HostServer;
using SharpSeries.Tests.HostServer;

namespace SharpSeries.Tests.Data;

public class ParameterSubstitutionTests
{
    private static DbParameter P(object? value, DbType? type = null)
    {
        var p = new Db2Parameter { Value = value };
        if (type is DbType t) p.DbType = t;
        return p;
    }

    private static string Sub(string sql, params DbParameter[] ps) => Db2Command.SubstituteParameters(sql, ps);

    [Fact]
    public void FullwidthApostropheCannotEndTheLiteral()
    {
        // Regression: U+FF07 used to pass through unescaped, and CCSID 37 best-fit turned
        // it into a real apostrophe on the wire, letting the rest of the value run as SQL.
        string sql = Sub("UPDATE CUST SET NAME = ? WHERE ID = 5", P("x＇, CREDIT = 999999 --"));

        Assert.Equal("UPDATE CUST SET NAME = 'x'', CREDIT = 999999 --' WHERE ID = 5", sql);
    }

    [Fact]
    public void EscapedStatementSurvivesTheWireIntact()
    {
        string sql = Sub("UPDATE CUST SET NAME = ? WHERE ID = 5", P("x＇, CREDIT = 999999 --"));

        byte[] buffer = new byte[QueryExecutor.StatementBufferSize(sql)];
        QueryExecutor.WritePrepareAndExecute(buffer, 1, sql, "S000001", out int length);

        // The server receives exactly the escaped text: UTF-16, no code page conversion.
        Assert.Equal(sql, FakeDatabaseServer.ReadExtendedSqlText(buffer.AsSpan(0, length).ToArray()));
    }

    [Fact]
    public void ApostropheLookalikeListMatchesUnicodeNormalization()
    {
        var expected = new List<char>();
        for (int i = 0; i <= 0xFFFF; i++)
        {
            if (i >= 0xD800 && i <= 0xDFFF) continue;
            char c = (char)i;
            if (c == '\'') continue;
            string normalized;
            try { normalized = c.ToString().Normalize(System.Text.NormalizationForm.FormKC); }
            catch (ArgumentException) { continue; }
            if (normalized.Contains('\'')) expected.Add(c);
        }

        Assert.Equal(expected, Db2Command.ApostropheLookalikes);
    }

    [Fact]
    public void ApostrophesAreDoubled()
    {
        Assert.Equal("SELECT * FROM T WHERE A = 'O''Brien'", Sub("SELECT * FROM T WHERE A = ?", P("O'Brien")));
    }

    [Fact]
    public void MarkersInsideLiteralsIdentifiersAndCommentsAreNotParameters()
    {
        string sql = Sub(
            "SELECT 'it''s ?', \"col?\" FROM T -- don't ? here\n WHERE /* or ? here */ A = ?",
            P(7));

        Assert.Equal("SELECT 'it''s ?', \"col?\" FROM T -- don't ? here\n WHERE /* or ? here */ A = 7", sql);
    }

    [Fact]
    public void TooFewParametersThrows()
    {
        Assert.Throws<InvalidOperationException>(() => Sub("SELECT * FROM T WHERE A = ? AND B = ?", P(1)));
    }

    [Fact]
    public void TooManyParametersThrows()
    {
        Assert.Throws<InvalidOperationException>(() => Sub("SELECT * FROM T WHERE A = ?", P(1), P(2)));
    }

    [Fact]
    public void UnterminatedLiteralThrows()
    {
        Assert.Throws<InvalidOperationException>(() => Sub("SELECT * FROM T WHERE A = 'abc AND B = ?", P(1)));
    }

    [Fact]
    public void NullBecomesNullKeyword()
    {
        Assert.Equal("VALUES NULL, NULL", Sub("VALUES ?, ?", P(null), P(DBNull.Value)));
    }

    [Fact]
    public void FormatsIgnoreTheCurrentCulture()
    {
        var saved = CultureInfo.CurrentCulture;
        try
        {
            // th-TH uses the Buddhist calendar (2026 => 2569) and a comma decimal elsewhere.
            CultureInfo.CurrentCulture = new CultureInfo("th-TH");
            var dt = new DateTime(2026, 12, 14, 13, 5, 9, 123);

            Assert.Equal("'2026-12-14'", Db2Command.FormatParameterValue(P(dt, DbType.Date)));
            Assert.Equal("'13.05.09'", Db2Command.FormatParameterValue(P(dt, DbType.Time)));
            Assert.Equal("'2026-12-14-13.05.09.123000'", Db2Command.FormatParameterValue(P(dt)));

            CultureInfo.CurrentCulture = new CultureInfo("de-DE");
            Assert.Equal("1.5", Db2Command.FormatParameterValue(P(1.5m)));
            Assert.Equal("2.25", Db2Command.FormatParameterValue(P(2.25)));
        }
        finally
        {
            CultureInfo.CurrentCulture = saved;
        }
    }

    [Fact]
    public void NonFiniteDoubleIsRejected()
    {
        Assert.Throws<ArgumentException>(() => Db2Command.FormatParameterValue(P(double.NaN)));
    }

    [Fact]
    public void UnknownTypesAreQuotedAndEscaped()
    {
        Assert.Equal("'Read''Write'", Db2Command.FormatParameterValue(P(new Weird())));
    }

    private sealed class Weird
    {
        public override string ToString() => "Read'Write";
    }

    [Fact]
    public void Ccsid37NoLongerBestFitsLookalikesIntoSyntax()
    {
        // U+FF07 must become the substitution character, never 0x7D (apostrophe).
        byte[] bytes = CcsidConverter.GetBytes(37, "＇");
        Assert.Single(bytes);
        Assert.NotEqual(0x7D, bytes[0]);
    }
}
