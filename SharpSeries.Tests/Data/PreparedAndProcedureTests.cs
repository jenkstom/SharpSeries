using System.Buffers.Binary;
using System.Data;
using SharpSeries.Data;
using SharpSeries.Encoding;
using SharpSeries.Tests.HostServer;

namespace SharpSeries.Tests.Data;

/// <summary>
/// Prepared commands kept on the server, and the result sets of stored procedures, against
/// <see cref="FakeDatabaseServer"/>.
/// </summary>
[Collection("Session timing")]
public class PreparedAndProcedureTests
{
    private const ushort CreateRpb = 0x1D00, PrepareExecute = 0x180D, Prepare = 0x1803, Execute = 0x1805,
        OpenFetch = 0x180E, CloseCursor = 0x180A, Commit = 0x1807, DeleteRpb = 0x1D02;

    private static List<int> ReadAll(System.Data.Common.DbDataReader reader)
    {
        var values = new List<int>();
        while (reader.Read()) values.Add(reader.GetInt32(0));
        return values;
    }

    [Fact]
    public async Task ReaderReturnsEveryResultSetOfAProcedure()
    {
        using var server = new FakeDatabaseServer { CallResultSets = 2 };
        server.Blocks.Enqueue(new RowBlock(new[] { 1, 2 }, ErrorClass: 2, ReturnCode: 701));
        server.Blocks.Enqueue(new RowBlock(new[] { 3 }, ErrorClass: 2, ReturnCode: 701));
        using var connection = await DatabaseFlowTests.OpenAsync(server);

        using var cmd = connection.CreateCommand();
        cmd.CommandText = "CALL P()";
        using (var reader = cmd.ExecuteReader())
        {
            Assert.Equal("N", reader.GetName(0));
            Assert.Equal(new[] { 1, 2 }, ReadAll(reader));
            Assert.True(reader.NextResult());
            Assert.Equal(new[] { 3 }, ReadAll(reader));
            Assert.False(reader.NextResult());
        }

        var ids = server.RequestIds;
        Assert.Equal(new ushort[] { CreateRpb, PrepareExecute, OpenFetch }, ids.Take(3));
        Assert.Equal(2, ids.Count(id => id == OpenFetch));
        Assert.Equal(DeleteRpb, ids[^1]);
        Assert.DoesNotContain(Commit, ids);
        // Moving on closes the first result set and keeps the rest (reuse indicator 0xF2).
        var firstClose = server.Requests.First(r => r[18] == 0x18 && r[19] == 0x0A);
        Assert.Equal(0xF2, firstClose[^1]);
    }

    [Fact]
    public async Task LobOutputSentAsALocatorIsReadBeforeTheStatementIsFreed()
    {
        const int locator = 0x01020304;
        byte[] text = CcsidConverter.GetBytes(1208, "a long value, é");
        using var server = new FakeDatabaseServer
        {
            Responder = r => BinaryPrimitives.ReadUInt16BigEndian(r.AsSpan(18, 2)) switch
            {
                Prepare => FakeDatabaseServer.Reply(0, 0, Block(0x3813, ClobLocatorMarker())),
                Execute => FakeDatabaseServer.Reply(0, 0, FakeDatabaseServer.SqlCaBlock(0, "00000"), Block(0x380E, LocatorRow(locator))),
                RetrieveLob => FakeDatabaseServer.Reply(0, 0, Block(0x3810, LobLength(text.Length)), Block(0x380F, LobData(text))),
                _ => null,
            },
        };
        using var connection = await DatabaseFlowTests.OpenAsync(server);

        using var cmd = new Db2Command("P", connection) { CommandType = CommandType.StoredProcedure };
        var output = new Db2Parameter { Direction = ParameterDirection.Output };
        cmd.Parameters.Add(output);
        cmd.ExecuteNonQuery();

        Assert.Equal("a long value, é", output.Value);
        var ids = server.RequestIds;
        Assert.True(ids.IndexOf(RetrieveLob) >= 0 && ids.IndexOf(RetrieveLob) < ids.IndexOf(DeleteRpb), string.Join(",", ids.Select(i => i.ToString("X4"))));
        var retrieve = server.Requests.First(r => BinaryPrimitives.ReadUInt16BigEndian(r.AsSpan(18, 2)) == RetrieveLob);
        Assert.Equal(locator, BinaryPrimitives.ReadInt32BigEndian(FakeDatabaseServer.Parameter(retrieve, 0x3818)));
        Assert.Equal(1, BinaryPrimitives.ReadInt32BigEndian(FakeDatabaseServer.Parameter(retrieve, 0x3828)));
    }

    private const ushort RetrieveLob = 0x1816;

    private static byte[] Block(ushort codePoint, byte[] data)
    {
        byte[] block = new byte[6 + data.Length];
        BinaryPrimitives.WriteInt32BigEndian(block, block.Length);
        BinaryPrimitives.WriteUInt16BigEndian(block.AsSpan(4, 2), codePoint);
        data.CopyTo(block, 6);
        return block;
    }

    // Super extended format describing one output marker: a nullable CLOB locator, CCSID 1208.
    private static byte[] ClobLocatorMarker()
    {
        byte[] f = new byte[16 + 48];
        BinaryPrimitives.WriteInt32BigEndian(f.AsSpan(4, 4), 1);           // fields
        BinaryPrimitives.WriteInt32BigEndian(f.AsSpan(12, 4), 4);          // row size
        BinaryPrimitives.WriteUInt16BigEndian(f.AsSpan(16 + 2, 2), 965);   // CLOB locator, nullable
        BinaryPrimitives.WriteInt32BigEndian(f.AsSpan(16 + 4, 4), 4);      // length
        BinaryPrimitives.WriteUInt16BigEndian(f.AsSpan(16 + 12, 2), 1208); // CCSID
        f[16 + 14] = 0xF1;                                                 // output
        BinaryPrimitives.WriteInt32BigEndian(f.AsSpan(16 + 26, 4), 1048576);
        BinaryPrimitives.WriteInt32BigEndian(f.AsSpan(16 + 32, 4), 48);    // no variable items
        return f;
    }

    // Extended result data: one row, one column, 2-byte indicators, the 4-byte locator.
    private static byte[] LocatorRow(int locator)
    {
        byte[] d = new byte[20 + 2 + 4];
        BinaryPrimitives.WriteInt32BigEndian(d.AsSpan(4, 4), 1);
        BinaryPrimitives.WriteUInt16BigEndian(d.AsSpan(8, 2), 1);
        BinaryPrimitives.WriteUInt16BigEndian(d.AsSpan(10, 2), 2);
        BinaryPrimitives.WriteInt32BigEndian(d.AsSpan(16, 4), 4);
        BinaryPrimitives.WriteInt32BigEndian(d.AsSpan(22, 4), locator);
        return d;
    }

    private static byte[] LobLength(int length)
    {
        byte[] d = new byte[6];
        BinaryPrimitives.WriteUInt16BigEndian(d, 4);
        BinaryPrimitives.WriteInt32BigEndian(d.AsSpan(2, 4), length);
        return d;
    }

    private static byte[] LobData(byte[] data)
    {
        byte[] d = new byte[6 + data.Length];
        BinaryPrimitives.WriteUInt16BigEndian(d, 1208);
        BinaryPrimitives.WriteInt32BigEndian(d.AsSpan(2, 4), data.Length);
        data.CopyTo(d, 6);
        return d;
    }

    [Fact]
    public async Task ProcedureWithoutResultSetsGivesAnEmptyReader()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await DatabaseFlowTests.OpenAsync(server);

        using var cmd = connection.CreateCommand();
        cmd.CommandText = "CALL P()";
        using (var reader = cmd.ExecuteReader())
        {
            Assert.False(reader.Read());
            Assert.False(reader.NextResult());
        }

        Assert.Equal(new ushort[] { CreateRpb, PrepareExecute, DeleteRpb }, server.RequestIds);
    }

    [Fact]
    public async Task PreparedCommandRunsAgainWithoutPreparing()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await DatabaseFlowTests.OpenAsync(server);

        using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "UPDATE T SET N = N + 1";
            cmd.Prepare();
            cmd.ExecuteNonQuery();
            cmd.ExecuteNonQuery();
            Assert.Equal(new ushort[] { CreateRpb, Prepare, Execute, Execute }, server.RequestIds);
        }

        // Disposing the command releases the statement.
        Assert.Equal(DeleteRpb, server.RequestIds[^1]);
        Assert.Equal(0, connection.HostServerManager!.OpenStatementCount);
    }

    [Fact]
    public async Task PreparedQueryReopensItsCursorAndKeepsTheStatement()
    {
        using var server = new FakeDatabaseServer();
        server.Blocks.Enqueue(new RowBlock(new[] { 1 }));
        server.Blocks.Enqueue(new RowBlock(Array.Empty<int>(), 2, 700));
        server.Blocks.Enqueue(new RowBlock(new[] { 2 }));
        using var connection = await DatabaseFlowTests.OpenAsync(server);

        using var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT N FROM T";
        cmd.Prepare();
        using (var reader = cmd.ExecuteReader()) Assert.Equal(new[] { 1 }, ReadAll(reader));
        using (var reader = cmd.ExecuteReader()) Assert.Equal(new[] { 2 }, ReadAll(reader));

        var ids = server.RequestIds;
        Assert.Equal(1, ids.Count(id => id == Prepare));
        Assert.Equal(2, ids.Count(id => id == OpenFetch));
        Assert.DoesNotContain(DeleteRpb, ids);
        // Each close keeps the statement (reuse indicator 0xF1).
        Assert.All(server.Requests.Where(r => r[18] == 0x18 && r[19] == 0x0A), r => Assert.Equal(0xF1, r[^1]));
        Assert.Equal(1, connection.HostServerManager!.OpenStatementCount);
    }

    [Fact]
    public async Task ChangingTheTextReleasesThePreparedStatement()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await DatabaseFlowTests.OpenAsync(server);

        using var cmd = connection.CreateCommand();
        cmd.CommandText = "UPDATE T SET N = 1";
        cmd.Prepare();
        cmd.CommandText = "UPDATE T SET N = 2";
        cmd.ExecuteNonQuery();

        Assert.Equal(new ushort[] { CreateRpb, Prepare, DeleteRpb, CreateRpb, PrepareExecute, DeleteRpb }, server.RequestIds);
    }

    [Fact]
    public async Task PreparedCommandPreparesAgainOnAnotherConnection()
    {
        using var server = new FakeDatabaseServer();
        var connection = await DatabaseFlowTests.OpenAsync(server);

        using var cmd = connection.CreateCommand();
        cmd.CommandText = "UPDATE T SET N = 1";
        cmd.Prepare();
        connection.Close();   // releases the statement with the session

        await connection.OpenAsync();
        cmd.ExecuteNonQuery();
        var ids = server.RequestIds;
        Assert.Equal(new ushort[] { CreateRpb, Prepare, Execute }, ids.Skip(ids.Count - 3));
    }
}
