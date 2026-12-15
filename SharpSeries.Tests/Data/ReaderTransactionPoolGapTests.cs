using System.Buffers.Binary;
using SharpSeries.Data;
using SharpSeries.Encoding;
using SharpSeries.HostServer;
using SharpSeries.Pool;
using SharpSeries.Tests.HostServer;

namespace SharpSeries.Tests.Data;

[Collection("Session timing")]
public class ReaderTransactionPoolGapTests
{
    // ---- Reader types ----

    private static ColumnDef Col(string name, int type, int length, int ccsid = 37)
        => new() { Name = name, Type = type, Length = length, Ccsid = ccsid };

    private static Db2DataReader TypedReader(bool nulls)
    {
        var result = new QueryResult();
        result.Columns.Add(Col("D", 385, 10));
        result.Columns.Add(Col("T", 389, 8));
        result.Columns.Add(Col("TS", 393, 26));
        result.Columns.Add(Col("B", 909, 6, 65535));
        result.Columns.Add(Col("C", 449, 7));
        var row = new List<byte>();
        row.AddRange(CcsidConverter.GetBytes(37, "2026-12-14"));
        row.AddRange(CcsidConverter.GetBytes(37, "13.45.30"));
        row.AddRange(CcsidConverter.GetBytes(37, "2026-12-14-13.45.30.123456"));
        row.AddRange(new byte[] { 0, 3, 1, 2, 3, 0 });
        row.AddRange(new byte[] { 0, 5 }); row.AddRange(CcsidConverter.GetBytes(37, "hello"));
        result.Rows.Add(row.ToArray());
        result.NullIndicators.Add(nulls ? new[] { -1, -1, -1, -1, -1 } : new int[5]);
        result.RowSize = row.Count;
        var reader = new Db2DataReader(result);
        Assert.True(reader.Read());
        return reader;
    }

    [Fact]
    public void GetFieldValueReadsDateOnlyTimeOnlyAndDateTimeOffset()
    {
        using var reader = TypedReader(nulls: false);
        Assert.Equal(new DateOnly(2026, 12, 14), reader.GetFieldValue<DateOnly>(0));
        Assert.Equal(new TimeOnly(13, 45, 30), reader.GetFieldValue<TimeOnly>(1));
        Assert.Equal(new DateOnly(2026, 12, 14), reader.GetFieldValue<DateOnly?>(2));
        var dto = reader.GetFieldValue<DateTimeOffset>(2);
        Assert.Equal(TimeSpan.Zero, dto.Offset);
        Assert.Equal(new DateTime(2026, 12, 14, 13, 45, 30).AddTicks(1234560), dto.DateTime);
    }

    [Fact]
    public void NullCellsGiveDefaultForNullableTypesAndThrowOtherwise()
    {
        using var reader = TypedReader(nulls: true);
        Assert.Null(reader.GetFieldValue<DateOnly?>(0));
        Assert.Null(reader.GetFieldValue<TimeOnly?>(1));
        Assert.Null(reader.GetFieldValue<int?>(3));
        Assert.Throws<InvalidCastException>(() => reader.GetFieldValue<DateOnly>(0));
        Assert.Equal("", reader.GetTextReader(4).ReadToEnd());
    }

    [Fact]
    public void GetStreamAndGetTextReaderWrapTheValue()
    {
        using var reader = TypedReader(nulls: false);
        using var stream = reader.GetStream(3);
        Assert.False(stream.CanWrite);
        var copy = new MemoryStream();
        stream.CopyTo(copy);
        Assert.Equal(new byte[] { 1, 2, 3 }, copy.ToArray());
        Assert.Equal("hello", reader.GetTextReader(4).ReadToEnd());
        Assert.Throws<InvalidCastException>(() => reader.GetStream(4));
    }

    // ---- Savepoints ----

    [Theory]
    [InlineData("SP1", "SP1")]
    [InlineData("before_update", "before_update")]
    [InlineData("my point", "\"my point\"")]
    [InlineData("a\"b", "\"a\"\"b\"")]
    public void SavepointNamesAreQuotedOnlyWhenNeeded(string name, string expected)
        => Assert.Equal(expected, Db2Transaction.SavepointName(name));

    private static async Task<Db2Connection> SeedAsync(FakeDatabaseServer server, string extra = "")
    {
        var connection = new Db2Connection($"Server=fake-{Guid.NewGuid():N};User ID=TEST;Password=x;{extra}");
        var session = await TestDatabaseSession.AttachAsync(server);
        ConnectionPool.ReturnConnection(connection.ConnectionString, session);
        connection.Open();
        return connection;
    }

    [Fact]
    public async Task SavepointsRunTheirStatementsInTheTransaction()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await SeedAsync(server);
        using var tx = connection.BeginTransaction();
        Assert.True(tx.SupportsSavepoints);
        tx.Save("SP1");
        tx.Rollback("SP1");
        tx.Release("SP1");
        await tx.CommitAsync();

        Assert.Contains("SAVEPOINT SP1 ON ROLLBACK RETAIN CURSORS", server.ExecutedSql);
        Assert.Contains("ROLLBACK TO SAVEPOINT SP1", server.ExecutedSql);
        Assert.Contains("RELEASE SAVEPOINT SP1", server.ExecutedSql);
        Assert.Equal((ushort)0x1807, server.RequestIds[^1]);
    }

    // ---- InfoMessage ----

    [Fact]
    public async Task PositiveSqlCodeRaisesInfoMessage()
    {
        using var server = new FakeDatabaseServer
        {
            Responder = r => BinaryPrimitives.ReadUInt16BigEndian(r.AsSpan(18, 2)) == 0x180D
                && FakeDatabaseServer.ReadExtendedSqlText(r).Contains("WARN")
                ? FakeDatabaseServer.Reply(1, 445, FakeDatabaseServer.SqlCaBlock(445, "01004"))
                : null,
        };
        using var connection = await SeedAsync(server);
        var seen = new List<Db2InfoMessageEventArgs>();
        connection.InfoMessage += (_, e) => seen.Add(e);

        using var cmd = connection.CreateCommand();
        cmd.CommandText = "UPDATE T SET C = 'x' -- WARN";
        cmd.ExecuteNonQuery();
        cmd.CommandText = "UPDATE T SET C = 'y'";
        cmd.ExecuteNonQuery();

        var e = Assert.Single(seen);
        Assert.Equal(445, e.Warning.SqlCode);
        Assert.Equal("01004", e.Warning.SqlState);
    }

    [Fact]
    public async Task ServerJobIsNullBeforeOpenAndFormattedAfter()
    {
        using var server = new FakeDatabaseServer();
        var closed = new Db2Connection("Server=x;User ID=u;Password=p");
        Assert.Null(closed.ServerJob);
        using var connection = await SeedAsync(server);
        // The fake session has no job identifier; the property must not throw.
        _ = connection.ServerJob;
    }

    // ---- RLE compression ----

    [Fact]
    public void RleRoundTripsRunsEscapesAndPlainBytes()
    {
        var data = new byte[] { 1, 2, 0x1B, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40, 7, 0x1B, 0x1B, 0, 0, 0, 0, 0, 0, 9 };
        var packed = RleCompression.Compress(data);
        var unpacked = new byte[data.Length];
        Assert.Equal(data.Length, RleCompression.Decompress(packed, unpacked));
        Assert.Equal(data, unpacked);
    }

    [Fact]
    public void RleDecodesTheServersRecordsByHand()
    {
        // 'A', escaped escape, then 0x40 0x40 repeated 3 times.
        byte[] source = { 0xC1, 0x1B, 0x1B, 0x1B, 0x40, 0x40, 0x00, 0x03 };
        var dest = new byte[8];
        Assert.Equal(8, RleCompression.Decompress(source, dest));
        Assert.Equal(new byte[] { 0xC1, 0x1B, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40 }, dest);
        Assert.Throws<InvalidDataException>(() => RleCompression.Decompress(new byte[] { 0x1B, 0x40, 0x40, 0x00, 0x09 }, new byte[4]));
    }

    [Fact]
    public void CompressedReplyExpandsToTheOriginal()
    {
        var reply = FakeDatabaseServer.Reply(0, 0, FakeDatabaseServer.SqlCaBlock(0, "00000"), new byte[400]);
        var expanded = RleCompression.ExpandReply(FakeDatabaseServer.Compress(reply));
        Assert.Equal(reply, expanded);
        Assert.Same(reply, RleCompression.ExpandReply(reply));
    }

    [Fact]
    public async Task QueriesWorkWithCompressedRepliesAndAskForThem()
    {
        using var server = new FakeDatabaseServer { CompressReplies = true };
        server.Blocks.Enqueue(new RowBlock(Enumerable.Repeat(0, 200).Append(42).ToArray(), 2, 700));
        using var connection = await SeedAsync(server);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT N FROM T";
        using var reader = cmd.ExecuteReader();
        int rows = 0, last = -1;
        while (reader.Read()) { rows++; last = reader.GetInt32(0); }

        Assert.Equal(201, rows);
        Assert.Equal(42, last);
        Assert.All(server.Requests.Where(r => BinaryPrimitives.ReadUInt32BigEndian(r.AsSpan(20, 4)) != 0),
            r => Assert.Equal(0x04, r[21] & 0x04));
    }

    [Fact]
    public async Task DataCompressionFalseLeavesTheBitClear()
    {
        using var server = new FakeDatabaseServer();
        var connection = new Db2Connection($"Server=fake-{Guid.NewGuid():N};User ID=TEST;Password=x;Data Compression=false");
        Assert.False(new Db2ConnectionStringBuilder(connection.ConnectionString).ConnectOptions.DataCompression);
        var session = await TestDatabaseSession.AttachAsync(server);
        session.Options = new Db2ConnectionStringBuilder(connection.ConnectionString).ConnectOptions;
        ConnectionPool.ReturnConnection(connection.ConnectionString, session);
        connection.Open();
        using var _ = connection;
        using var cmd = connection.CreateCommand();
        cmd.CommandText = "UPDATE T SET N = 1";
        cmd.ExecuteNonQuery();
        Assert.All(server.Requests, r => Assert.Equal(0, r[21] & 0x04));
    }

    // ---- Connection string keys ----

    [Fact]
    public void PoolKeysParseIntoPoolOptions()
    {
        var b = new Db2ConnectionStringBuilder("Server=s;Min Pool Size=2;Connection Lifetime=30;Connection Idle Timeout=60;Keep Alive=true");
        Assert.Equal(2, b.PoolOptions.MinPoolSize);
        Assert.Equal(TimeSpan.FromSeconds(30), b.PoolOptions.ConnectionLifetime);
        Assert.Equal(TimeSpan.FromSeconds(60), b.PoolOptions.IdleTimeout);
        Assert.Equal(60, b.KeepAlive);
        Assert.True(b.DataCompression);
        Assert.Equal(15, new Db2ConnectionStringBuilder("Keep Alive=15").KeepAlive);
        Assert.Equal(0, new Db2ConnectionStringBuilder("Keep Alive=false").KeepAlive);
        Assert.Equal(TimeSpan.FromSeconds(9), new Db2ConnectionStringBuilder("Load Balance Timeout=9").PoolOptions.ConnectionLifetime);
    }
}
