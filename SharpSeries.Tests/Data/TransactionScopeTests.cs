using System.Transactions;
using SharpSeries.Data;
using SharpSeries.Pool;
using SharpSeries.Tests.HostServer;

namespace SharpSeries.Tests.Data;

[Collection("Session timing")]
public class TransactionScopeTests
{
    private const ushort CreateRpb = 0x1D00, PrepareExecute = 0x180D, Commit = 0x1807, Rollback = 0x1808, DeleteRpb = 0x1D02;
    private static readonly ushort[] Begin = { Commit, CreateRpb, PrepareExecute, DeleteRpb };
    private static readonly ushort[] Statement = { CreateRpb, PrepareExecute, DeleteRpb };

    private static async Task<(Db2Connection, string)> SeedAsync(FakeDatabaseServer server, string extra = "")
    {
        var connection = new Db2Connection($"Server=fake-{Guid.NewGuid():N};User ID=TEST;Password=x;{extra}");
        var session = await TestDatabaseSession.AttachAsync(server);
        ConnectionPool.ReturnConnection(connection.ConnectionString, session);
        return (connection, connection.ConnectionString);
    }

    private static void Insert(Db2Connection connection)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = "INSERT INTO T VALUES (1)";
        cmd.ExecuteNonQuery();
    }

    [Fact]
    public async Task CompletedScopeCommitsTheWorkOnce()
    {
        using var server = new FakeDatabaseServer();
        var (connection, _) = await SeedAsync(server);
        using (var scope = new TransactionScope(TransactionScopeOption.Required,
                   new TransactionOptions { IsolationLevel = System.Transactions.IsolationLevel.RepeatableRead }))
        {
            connection.Open();
            Insert(connection);
            scope.Complete();
        }
        connection.Dispose();

        Assert.Equal("SET TRANSACTION ISOLATION LEVEL ALL", server.ExecutedSql[0]);
        Assert.Equal(Begin.Concat(Statement).Append(Commit), server.RequestIds);
    }

    [Fact]
    public async Task ScopeLeftWithoutCompleteRollsBack()
    {
        using var server = new FakeDatabaseServer();
        var (connection, _) = await SeedAsync(server);
        using (new TransactionScope())
        {
            connection.Open();
            Insert(connection);
        }
        connection.Dispose();

        Assert.Equal(Begin.Concat(Statement).Append(Rollback), server.RequestIds);
    }

    [Fact]
    public async Task ConnectionClosedInsideTheScopeKeepsItsSessionUntilTheScopeEnds()
    {
        using var server = new FakeDatabaseServer();
        var (connection, cs) = await SeedAsync(server);
        using (var scope = new TransactionScope())
        {
            connection.Open();
            Insert(connection);
            connection.Close();

            // Reopening in the scope carries on in the same session and transaction.
            using var again = new Db2Connection(cs);
            again.Open();
            Insert(again);
            again.Close();
            scope.Complete();
        }

        Assert.Equal(Begin.Concat(Statement).Concat(Statement).Append(Commit), server.RequestIds);
        // Afterwards the session is back in the pool, out of the transaction.
        using var later = new Db2Connection(cs);
        later.Open();
        Insert(later);
    }

    [Fact]
    public async Task EnlistFalseLeavesTheConnectionOutOfTheScope()
    {
        using var server = new FakeDatabaseServer();
        var (connection, _) = await SeedAsync(server, "Enlist=false");
        using (new TransactionScope())
        {
            connection.Open();
            Insert(connection);
        }
        connection.Dispose();

        Assert.Equal(Statement, server.RequestIds);
    }

    [Fact]
    public async Task LocalTransactionCannotStartInsideAnEnlistedConnection()
    {
        using var server = new FakeDatabaseServer();
        var (connection, _) = await SeedAsync(server);
        using (new TransactionScope())
        {
            connection.Open();
            Assert.Throws<InvalidOperationException>(() => connection.BeginTransaction());
        }
        connection.Dispose();
    }
}
