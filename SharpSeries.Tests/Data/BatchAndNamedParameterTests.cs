using System.Buffers.Binary;
using System.Data;
using System.Data.Common;
using SharpSeries.Data;
using SharpSeries.HostServer;
using SharpSeries.Tests.HostServer;

namespace SharpSeries.Tests.Data;

/// <summary>Named parameter markers, multi-row parameter data and <see cref="Db2Batch"/>.</summary>
[Collection("Session timing")]
public class BatchAndNamedParameterTests
{
    private static Db2Parameter P(string name, object? value) => new() { ParameterName = name, Value = value ?? DBNull.Value };

    [Theory]
    [InlineData("SELECT * FROM T WHERE A = @a AND B = :b", "SELECT * FROM T WHERE A = ? AND B = ?", "a,b")]
    [InlineData("UPDATE T SET X = @a WHERE Y = @a", "UPDATE T SET X = ? WHERE Y = ?", "a,a")]
    [InlineData("SELECT '@a', \"@a\", @a -- @a\n FROM T /* :a */", "SELECT '@a', \"@a\", ? -- @a\n FROM T /* :a */", "a")]
    [InlineData("SELECT @other, x@a FROM T", "SELECT @other, x@a FROM T", "")]
    [InlineData("L1: BEGIN END", "L1: BEGIN END", "")]
    public void NamedMarkersBecomePositional(string sql, string expected, string names)
    {
        var (rewritten, found) = Db2Command.RewriteNamedMarkers(sql, n => n.Equals("a", StringComparison.OrdinalIgnoreCase) || n == "b");
        Assert.Equal(expected, rewritten);
        Assert.Equal(names, string.Join(",", found));
    }

    [Fact]
    public void NamedParametersBindInMarkerOrderWhateverTheirCollectionOrder()
    {
        var parameters = new Db2ParameterCollection { P("@b", 2), P(":a", 1), P("c", 3) };
        var statement = Db2Command.ResolveStatement("VALUES (:a, @b, @c, @a)", CommandType.Text, parameters);
        Assert.Equal("VALUES (?, ?, ?, ?)", statement.Sql);
        Assert.Equal(new object[] { 1, 2, 3, 1 }, statement.Bound.Select(p => p.Value!));
    }

    [Fact]
    public void MixingNamedAndPositionalMarkersIsRejected()
    {
        var parameters = new Db2ParameterCollection { P("@a", 1), P("@b", 2) };
        var ex = Assert.Throws<InvalidOperationException>(() => Db2Command.ResolveStatement("VALUES (@a, ?)", CommandType.Text, parameters));
        Assert.Contains("mixes", ex.Message);
    }

    [Fact]
    public void PositionalParametersStillWorkWhenTheyHaveNames()
    {
        var parameters = new Db2ParameterCollection { P("@a", 1), P("@b", 2) };
        var statement = Db2Command.ResolveStatement("VALUES (?, ?)", CommandType.Text, parameters);
        Assert.Equal("VALUES (?, ?)", statement.Sql);
        Assert.Equal(2, statement.Bound.Count);
    }

    [Fact]
    public void RowsShareOneFormatWithIndicatorsFirst()
    {
        var rows = new List<IReadOnlyList<DbParameter>>
        {
            new[] { P("a", 1), P("b", "x"), P("c", 1.5m) },
            new[] { P("a", 2), P("b", "longer"), P("c", 2.25m) },
            new[] { P("a", null), P("b", null), P("c", 3m) },
        };
        var set = ParameterEncoder.EncodeRows(rows, server: null)!;
        Assert.NotNull(set);
        Assert.Equal(3, set.RowCount);
        Assert.Equal(496, set.Formats[0].Type);
        Assert.Equal(464, set.Formats[1].Type);
        Assert.Equal(2 + 6 * 2, set.Formats[1].Length);      // the longest text
        Assert.Equal(2, set.Formats[2].Scale);                // the largest scale

        var data = set.Data;
        int rowSize = set.Formats.Sum(f => f.Length);
        Assert.Equal(3, BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(4, 4)));
        Assert.Equal(rowSize, BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(16, 4)));
        Assert.Equal(20 + 3 * (3 * 2 + rowSize), data.Length);
        // Row 3's first two indicators are null; its third is not.
        int third = 20 + 2 * 3 * 2;
        Assert.Equal(-1, BinaryPrimitives.ReadInt16BigEndian(data.AsSpan(third, 2)));
        Assert.Equal(-1, BinaryPrimitives.ReadInt16BigEndian(data.AsSpan(third + 2, 2)));
        Assert.Equal(0, BinaryPrimitives.ReadInt16BigEndian(data.AsSpan(third + 4, 2)));
        // Row 2's integer follows row 1's values.
        int values = 20 + 3 * 3 * 2;
        Assert.Equal(2, BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(values + rowSize, 4)));
    }

    [Fact]
    public void RowsWithALobOrMismatchedTypesCannotBeBlockedWithoutAMarkerFormat()
    {
        var lob = new List<IReadOnlyList<DbParameter>>
        {
            new[] { P("a", new byte[40000]) },
            new[] { P("a", new byte[1]) },
        };
        Assert.Null(ParameterEncoder.EncodeRows(lob, server: null));

        var mixed = new List<IReadOnlyList<DbParameter>> { new[] { P("a", 1) }, new[] { P("a", "two") } };
        Assert.Null(ParameterEncoder.EncodeRows(mixed, server: null));

        var marker = new SharpSeries.HostServer.ColumnDef { Type = 449, Length = 12, Ccsid = 37 };
        var set = ParameterEncoder.EncodeRows(mixed, new[] { marker });
        Assert.NotNull(set);
        Assert.Equal(448, set!.Formats[0].Type);
    }

    [Fact]
    public async Task BatchOfOneInsertIsSentAsOneBlockedExecute()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await DatabaseFlowTests.OpenAsync(server);

        using var batch = connection.CreateBatch();
        for (int i = 0; i < 5; i++)
        {
            var command = new Db2BatchCommand("INSERT INTO T (N) VALUES (@n)");
            command.Parameters.Add(P("@n", i));
            batch.BatchCommands.Add(command);
        }
        var update = new Db2BatchCommand("UPDATE T SET N = N + 1");
        batch.BatchCommands.Add(update);

        batch.ExecuteNonQuery();

        var executes = server.Requests.Where(r => r[18] == 0x18 && r[19] == 0x05).ToList();
        Assert.Single(executes);
        var data = FakeDatabaseServer.Parameter(executes[0], 0x381F)!;
        Assert.Equal(5, BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(4, 4)));
        Assert.NotNull(FakeDatabaseServer.Parameter(executes[0], 0x3814));
        Assert.Equal(new[] { "INSERT INTO T (N) VALUES (?)", "UPDATE T SET N = N + 1" }, server.ExecutedSql);
    }

    [Fact]
    public async Task BatchRunsCommandsThatCannotBeBlockedOneByOne()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await DatabaseFlowTests.OpenAsync(server);

        using var batch = connection.CreateBatch();
        foreach (var value in new object[] { 1, "two" })
        {
            var command = new Db2BatchCommand("INSERT INTO T (N) VALUES (?)");
            command.Parameters.Add(P("p", value));
            batch.BatchCommands.Add(command);
        }
        batch.ExecuteNonQuery();

        // The prepare described an INTEGER marker, which cannot carry "two": two executes.
        Assert.Equal(2, server.ExecutedSql.Count(s => s.StartsWith("INSERT")));
    }

    [Fact]
    public async Task OnlyTheLastCommandOfABatchMayReturnRows()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await DatabaseFlowTests.OpenAsync(server);
        using var batch = connection.CreateBatch();
        batch.BatchCommands.Add(new Db2BatchCommand("SELECT N FROM T"));
        batch.BatchCommands.Add(new Db2BatchCommand("DELETE FROM T"));
        Assert.Throws<NotSupportedException>(() => batch.ExecuteReader());
    }

    [Fact]
    public void ProviderFactoryCreatesBatches()
    {
        Assert.True(Db2ProviderFactory.Instance.CanCreateBatch);
        Assert.IsType<Db2Batch>(Db2ProviderFactory.Instance.CreateBatch());
        Assert.IsType<Db2BatchCommand>(Db2ProviderFactory.Instance.CreateBatchCommand());
    }
}
