using System.Buffers.Binary;
using System.Data;
using System.Data.Common;
using SharpSeries.Data;
using SharpSeries.Encoding;
using SharpSeries.HostServer;
using SharpSeries.Tests.HostServer;

namespace SharpSeries.Tests.Data;

/// <summary>
/// Parameters are bound on the server: the statement text goes as written, and values
/// travel separately as parameter marker data (0x381F).
/// </summary>
public class ParameterBindingTests
{
    private static DbParameter P(object? value, DbType? type = null, ParameterDirection direction = ParameterDirection.Input)
    {
        var p = new Db2Parameter { Value = value, Direction = direction };
        if (type is DbType t) p.DbType = t;
        return p;
    }

    [Fact]
    public void MarkersInsideLiteralsIdentifiersAndCommentsAreNotCounted()
    {
        Assert.Equal(2, Db2Command.CountParameterMarkers("SELECT '?', \"a?\" FROM T -- ?\nWHERE A = ? /* ? */ AND B = ?"));
        Assert.Equal(1, Db2Command.CountParameterMarkers("VALUES 'it''s ?', ?"));
    }

    [Fact]
    public void UnterminatedLiteralThrows()
    {
        Assert.Throws<InvalidOperationException>(() => Db2Command.CountParameterMarkers("SELECT 'abc FROM T WHERE A = ?"));
        Assert.Throws<InvalidOperationException>(() => Db2Command.CountParameterMarkers("SELECT 1 /* ?"));
    }

    [Fact]
    public async Task ValuesTravelAsMarkerDataNotAsSqlText()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await DatabaseFlowTests.OpenAsync(server);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = "UPDATE T SET NAME = ? WHERE ID = ?";
        cmd.Parameters.Add(new Db2Parameter { Value = "O'Brien'; DROP TABLE T --" });
        cmd.Parameters.Add(new Db2Parameter { Value = 42 });
        cmd.ExecuteNonQuery();

        Assert.Equal(new[] { "UPDATE T SET NAME = ? WHERE ID = ?" }, server.ExecutedSql);
        Assert.Contains((ushort)0x1E00, server.RequestIds); // the marker format was sent
        byte[] data = Assert.Single(server.ParameterData);

        // Header: one row of two values, 2-byte indicators, both not null.
        Assert.Equal(1, BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(4, 4)));
        Assert.Equal(2, BinaryPrimitives.ReadInt16BigEndian(data.AsSpan(8, 2)));
        Assert.Equal(0, BinaryPrimitives.ReadInt16BigEndian(data.AsSpan(20, 2)));
        Assert.Equal(0, BinaryPrimitives.ReadInt16BigEndian(data.AsSpan(22, 2)));

        // The string as UTF-16 VARGRAPHIC: a character count, then the text unchanged.
        string text = "O'Brien'; DROP TABLE T --";
        int value = 24;
        Assert.Equal(text.Length, BinaryPrimitives.ReadUInt16BigEndian(data.AsSpan(value, 2)));
        Assert.Equal(text, System.Text.Encoding.BigEndianUnicode.GetString(data, value + 2, text.Length * 2));
        // The INTEGER follows the string's slot.
        Assert.Equal(42, BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(data.Length - 4, 4)));
    }

    [Fact]
    public async Task TooFewOrTooManyParametersThrowWithoutSendingAnything()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await DatabaseFlowTests.OpenAsync(server);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = "UPDATE T SET N = ? WHERE N = ?";
        cmd.Parameters.Add(new Db2Parameter { Value = 1 });
        Assert.Throws<InvalidOperationException>(() => cmd.ExecuteNonQuery());
        cmd.Parameters.Add(new Db2Parameter { Value = 2 });
        cmd.Parameters.Add(new Db2Parameter { Value = 3 });
        Assert.Throws<InvalidOperationException>(() => cmd.ExecuteNonQuery());
        Assert.Empty(server.Requests);
    }

    [Fact]
    public void ValuesAreDescribedByTheirOwnType()
    {
        var set = ParameterEncoder.Encode(new[]
        {
            P(5), P(5L), P((short)5), P(1.5), P(12.345m), P("x"), P(new byte[] { 1, 2 }), P(true),
        }, server: null);
        Assert.Equal(new[] { 496, 492, 500, 480, 484, 464, 908, 500 }, set.Formats.Select(f => f.Type & ~1));
        Assert.Equal(1200, set.Formats[5].Ccsid);
        Assert.Equal(3, set.Formats[4].Scale);
    }

    [Fact]
    public void NullValuesSendANegativeIndicator()
    {
        var set = ParameterEncoder.Encode(new[] { P(DBNull.Value, DbType.Int32), P(null, DbType.String) }, server: null);
        Assert.Equal(-1, BinaryPrimitives.ReadInt16BigEndian(set.Data.AsSpan(20, 2)));
        Assert.Equal(-1, BinaryPrimitives.ReadInt16BigEndian(set.Data.AsSpan(22, 2)));
        Assert.Equal(496, set.Formats[0].Type & ~1);
    }

    [Fact]
    public void NonFiniteDoubleIsRejected()
    {
        Assert.Throws<ArgumentException>(() => ParameterEncoder.Encode(new[] { P(double.NaN) }, server: null));
    }

    [Fact]
    public void OutputParametersUseTheServersMarkerFormat()
    {
        var marker = new ColumnDef { Type = 485, Length = 4, Precision = 7, Scale = 2, Ccsid = 0 };
        var set = ParameterEncoder.Encode(new[] { P(null, direction: ParameterDirection.Output) }, new List<ColumnDef> { marker });
        Assert.Equal(484, set.Formats[0].Type & ~1);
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
