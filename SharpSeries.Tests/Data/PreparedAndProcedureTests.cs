using SharpSeries.Data;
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
