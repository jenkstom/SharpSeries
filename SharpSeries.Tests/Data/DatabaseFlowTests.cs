using System.Data;
using SharpSeries.Data;
using SharpSeries.Pool;
using SharpSeries.Tests.HostServer;

namespace SharpSeries.Tests.Data;

/// <summary>
/// End-to-end tests of the ADO.NET classes against <see cref="FakeDatabaseServer"/>:
/// each test seeds the connection pool with a session attached to the fake server, then
/// checks the requests the provider sends.
/// </summary>
public class DatabaseFlowTests
{
    private const ushort CreateRpb = 0x1D00, PrepareExecute = 0x180D, Prepare = 0x1803,
        OpenFetch = 0x180E, Fetch = 0x180B, CloseCursor = 0x180A, Commit = 0x1807, Rollback = 0x1808;

    private static async Task<Db2Connection> OpenAsync(FakeDatabaseServer server)
    {
        // A unique server name gives each test its own pool queue.
        var connection = new Db2Connection($"Server=fake-{Guid.NewGuid():N};User ID=TEST;Password=x");
        var session = await TestDatabaseSession.AttachAsync(server);
        ConnectionPool.ReturnConnection(connection.ConnectionString, session);
        await connection.OpenAsync();
        return connection;
    }

    private static List<int> ReadAll(Db2Connection connection)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT N FROM T";
        using var reader = cmd.ExecuteReader();
        var values = new List<int>();
        while (reader.Read())
            values.Add(reader.GetInt32(0));
        return values;
    }

    [Fact]
    public async Task ReaderFetchesEveryBlockUntilTheServerSaysItIsDone()
    {
        using var server = new FakeDatabaseServer();
        server.Blocks.Enqueue(new RowBlock(new[] { 1, 2, 3 }));                  // open: more to come
        server.Blocks.Enqueue(new RowBlock(new[] { 4, 5 }));                     // fetch 1: more to come
        server.Blocks.Enqueue(new RowBlock(new[] { 6 }, ErrorClass: 2, ReturnCode: 701)); // fetch 2: last block
        using var connection = await OpenAsync(server);

        Assert.Equal(new[] { 1, 2, 3, 4, 5, 6 }, ReadAll(connection));
        Assert.Equal(
            new ushort[] { CreateRpb, Prepare, OpenFetch, Fetch, Fetch, CloseCursor, Commit },
            server.RequestIds);
    }

    [Fact]
    public async Task ReaderSkipsEmptyBlocksAndStopsAtEndOfData()
    {
        using var server = new FakeDatabaseServer();
        server.Blocks.Enqueue(new RowBlock(new[] { 1 }));
        server.Blocks.Enqueue(new RowBlock(Array.Empty<int>(), ErrorClass: 1, ReturnCode: 100));
        using var connection = await OpenAsync(server);

        Assert.Equal(new[] { 1 }, ReadAll(connection));
        Assert.Equal(1, server.RequestIds.Count(id => id == Fetch));
    }

    [Fact]
    public async Task ReaderDoesNotCloseACursorTheServerAlreadyClosed()
    {
        using var server = new FakeDatabaseServer();
        server.Blocks.Enqueue(new RowBlock(new[] { 1, 2 }, ErrorClass: 2, ReturnCode: 700));
        using var connection = await OpenAsync(server);

        Assert.Equal(new[] { 1, 2 }, ReadAll(connection));
        Assert.DoesNotContain(Fetch, server.RequestIds);
        Assert.DoesNotContain(CloseCursor, server.RequestIds);
    }

    [Fact]
    public async Task HasRowsLooksAheadWhenTheFirstBlockIsEmpty()
    {
        using var server = new FakeDatabaseServer();
        server.Blocks.Enqueue(new RowBlock(Array.Empty<int>()));
        server.Blocks.Enqueue(new RowBlock(new[] { 9 }, ErrorClass: 2, ReturnCode: 701));
        using var connection = await OpenAsync(server);

        using var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT N FROM T";
        using var reader = cmd.ExecuteReader();
        Assert.True(reader.HasRows);
        Assert.True(reader.Read());
        Assert.Equal(9, reader.GetInt32(0));
        Assert.False(reader.Read());
    }

    [Fact]
    public async Task ReaderClosesItsOwnCursorWhenAnotherQueryRanLater()
    {
        using var server = new FakeDatabaseServer();
        server.Blocks.Enqueue(new RowBlock(new[] { 1 }));
        server.Blocks.Enqueue(new RowBlock(new[] { 2 }));
        using var connection = await OpenAsync(server);

        using var first = connection.CreateCommand();
        first.CommandText = "SELECT N FROM A";
        var firstReader = first.ExecuteReader();
        using var second = connection.CreateCommand();
        second.CommandText = "SELECT N FROM B";
        var secondReader = second.ExecuteReader();

        firstReader.Close();
        secondReader.Close();

        var closes = server.Requests.Where(r => r[18] == 0x18 && r[19] == 0x0A).ToList();
        Assert.Equal(2, closes.Count);
        Assert.Equal(1, closes[0][35]); // first reader's RPB
        Assert.Equal(2, closes[1][35]); // second reader's RPB
    }

    [Fact]
    public async Task OutsideATransactionEachStatementIsCommitted()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await OpenAsync(server);

        using var cmd = connection.CreateCommand();
        cmd.CommandText = "INSERT INTO T VALUES (1)";
        cmd.ExecuteNonQuery();

        Assert.Equal(new ushort[] { CreateRpb, PrepareExecute, Commit }, server.RequestIds);
    }

    [Fact]
    public async Task RollbackUndoesTheTransactionInsteadOfCommittingEachStatement()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await OpenAsync(server);

        using (var tx = connection.BeginTransaction())
        {
            foreach (var sql in new[] { "INSERT INTO T VALUES (1)", "UPDATE T SET N = 2" })
            {
                using var cmd = connection.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText = sql;
                cmd.ExecuteNonQuery();
            }
            tx.Rollback();
        }

        Assert.Equal(new ushort[]
        {
            CreateRpb, PrepareExecute, Commit,   // SET TRANSACTION ISOLATION LEVEL CS (closes previous unit of work)
            CreateRpb, PrepareExecute,           // INSERT, not committed
            CreateRpb, PrepareExecute,           // UPDATE, not committed
            Rollback,
            CreateRpb, PrepareExecute, Commit,   // SET TRANSACTION ISOLATION LEVEL NONE
        }, server.RequestIds);
        Assert.Equal(new[]
        {
            "SET TRANSACTION ISOLATION LEVEL CS",
            "INSERT INTO T VALUES (1)",
            "UPDATE T SET N = 2",
            "SET TRANSACTION ISOLATION LEVEL NONE",
        }, server.ExecutedSql);
    }

    [Fact]
    public async Task CommitCommitsOnceAtTheEnd()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await OpenAsync(server);

        using var tx = connection.BeginTransaction(IsolationLevel.Serializable);
        using (var cmd = connection.CreateCommand())
        {
            cmd.Transaction = tx;
            cmd.CommandText = "INSERT INTO T VALUES (1)";
            cmd.ExecuteNonQuery();
        }
        tx.Commit();

        Assert.Equal("SET TRANSACTION ISOLATION LEVEL RR", server.ExecutedSql[0]);
        var ids = server.RequestIds;
        int insert = 4; // RPB, execute, commit (SET TRANSACTION), RPB, then the INSERT execute
        Assert.Equal(PrepareExecute, ids[insert]);
        Assert.Equal(Commit, ids[insert + 1]);
        Assert.DoesNotContain(Rollback, ids);
    }

    [Fact]
    public async Task FailedStatementInsideATransactionLeavesTheDecisionToTheCaller()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await OpenAsync(server);
        using var tx = connection.BeginTransaction();

        using var cmd = connection.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = "INSERT INTO FAIL VALUES (1)";
        Assert.Throws<InvalidOperationException>(() => cmd.ExecuteNonQuery());

        // No automatic rollback or commit: earlier work in the transaction is still pending.
        Assert.Equal(new ushort[] { CreateRpb, PrepareExecute, Commit, CreateRpb, PrepareExecute }, server.RequestIds);
    }

    [Fact]
    public async Task DisposingAnUncommittedTransactionRollsBack()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await OpenAsync(server);

        using (var tx = connection.BeginTransaction())
        {
            using var cmd = connection.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = "INSERT INTO T VALUES (1)";
            cmd.ExecuteNonQuery();
        }

        Assert.Contains(Rollback, server.RequestIds);
        Assert.Equal("SET TRANSACTION ISOLATION LEVEL NONE", server.ExecutedSql[^1]);
    }

    [Fact]
    public async Task ClosingTheConnectionRollsBackAnOpenTransaction()
    {
        using var server = new FakeDatabaseServer();
        var connection = await OpenAsync(server);
        var tx = connection.BeginTransaction();

        connection.Close();

        Assert.Contains(Rollback, server.RequestIds);
        Assert.Throws<InvalidOperationException>(() => tx.Commit());
    }

    [Fact]
    public async Task ReaderInsideATransactionDoesNotCommit()
    {
        using var server = new FakeDatabaseServer();
        server.Blocks.Enqueue(new RowBlock(new[] { 1 }, ErrorClass: 2, ReturnCode: 701));
        using var connection = await OpenAsync(server);
        using var tx = connection.BeginTransaction();

        Assert.Equal(new[] { 1 }, ReadAll(connection));

        var afterBegin = server.RequestIds.Skip(3).ToList();
        Assert.Equal(new ushort[] { CreateRpb, Prepare, OpenFetch, CloseCursor }, afterBegin);
    }

    [Fact]
    public async Task SecondConcurrentTransactionIsRejected()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await OpenAsync(server);
        using var tx = connection.BeginTransaction();

        Assert.Throws<InvalidOperationException>(() => connection.BeginTransaction());
    }
}
