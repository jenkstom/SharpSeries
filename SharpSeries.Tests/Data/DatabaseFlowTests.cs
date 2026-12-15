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
[Collection("Session timing")]
public class DatabaseFlowTests
{
    private const ushort CreateRpb = 0x1D00, PrepareExecute = 0x180D, Prepare = 0x1803,
        OpenFetch = 0x180E, Fetch = 0x180B, CloseCursor = 0x180A, Commit = 0x1807, Rollback = 0x1808,
        DeleteRpb = 0x1D02;

    // What BeginTransaction sends: close the previous unit of work, then SET TRANSACTION
    // as the first statement of the new one, with no commit after it.
    private static readonly ushort[] Begin = { Commit, CreateRpb, PrepareExecute, DeleteRpb };

    internal static async Task<Db2Connection> OpenAsync(FakeDatabaseServer server, string extra = "")
    {
        // A unique server name gives each test its own pool queue.
        var connection = new Db2Connection($"Server=fake-{Guid.NewGuid():N};User ID=TEST;Password=x;{extra}");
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
            new ushort[] { CreateRpb, Prepare, OpenFetch, Fetch, Fetch, CloseCursor, DeleteRpb },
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
    public async Task OutsideATransactionAStatementTakesEffectWithoutACommit()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await OpenAsync(server);

        using var cmd = connection.CreateCommand();
        cmd.CommandText = "INSERT INTO T VALUES (1)";
        cmd.ExecuteNonQuery();

        // The session runs at *NONE outside transactions: a COMMIT here would only close
        // the cursors of other readers still open.
        Assert.Equal(new ushort[] { CreateRpb, PrepareExecute, DeleteRpb }, server.RequestIds);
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

        Assert.Equal(Begin.Concat(new ushort[]
        {
            CreateRpb, PrepareExecute, DeleteRpb,   // INSERT, not committed
            CreateRpb, PrepareExecute, DeleteRpb,   // UPDATE, not committed
            Rollback,                               // ends the unit of work and its isolation level
        }), server.RequestIds);
        Assert.Equal(new[]
        {
            "SET TRANSACTION ISOLATION LEVEL CS",
            "INSERT INTO T VALUES (1)",
            "UPDATE T SET N = 2",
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
        Assert.Equal(Begin.Concat(new ushort[] { CreateRpb, PrepareExecute, DeleteRpb, Commit }), server.RequestIds);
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
        var error = Assert.Throws<Db2Exception>(() => cmd.ExecuteNonQuery());
        Assert.Equal(-204, error.ReturnCode);

        // No automatic rollback or commit: earlier work in the transaction is still pending.
        Assert.Equal(Begin.Concat(new ushort[] { CreateRpb, PrepareExecute, DeleteRpb }), server.RequestIds);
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

        Assert.Equal(Rollback, server.RequestIds[^1]);
        Assert.DoesNotContain(Commit, server.RequestIds.Skip(Begin.Length));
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

        var afterBegin = server.RequestIds.Skip(Begin.Length).ToList();
        Assert.Equal(new ushort[] { CreateRpb, Prepare, OpenFetch, CloseCursor, DeleteRpb }, afterBegin);
    }

    [Fact]
    public async Task FailedQueryReleasesItsRpb()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await OpenAsync(server);

        using var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT N FROM FAIL";
        Assert.Throws<Db2Exception>(() => cmd.ExecuteReader());

        Assert.Equal(new ushort[] { CreateRpb, Prepare, DeleteRpb }, server.RequestIds);
    }

    [Fact]
    public async Task SecondConcurrentTransactionIsRejected()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await OpenAsync(server);
        using var tx = connection.BeginTransaction();

        Assert.Throws<InvalidOperationException>(() => connection.BeginTransaction());
    }

    private static int IdleSessions(Db2Connection connection)
        => HostServerConnectionPool<SharpSeries.HostServer.HostServerConnectionManager>.IdleCount(connection.ConnectionString);

    [Fact]
    public async Task DisposeReturnsTheSessionToThePool()
    {
        using var server = new FakeDatabaseServer();
        var connection = await OpenAsync(server);
        Assert.Equal(0, IdleSessions(connection));

        connection.Dispose();

        Assert.Equal(ConnectionState.Closed, connection.State);
        Assert.Equal(1, IdleSessions(connection));
    }

    [Fact]
    public async Task ClosingTheConnectionReleasesCursorsOfReadersLeftOpen()
    {
        using var server = new FakeDatabaseServer();
        server.Blocks.Enqueue(new RowBlock(new[] { 1, 2 }));            // more rows may follow
        using var connection = await OpenAsync(server);

        var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT N FROM T";
        var reader = cmd.ExecuteReader();
        Assert.True(reader.Read());

        connection.Close();

        Assert.Equal(new ushort[] { CreateRpb, Prepare, OpenFetch, CloseCursor, DeleteRpb }, server.RequestIds);
        Assert.Equal(1, IdleSessions(connection));

        // The reader is cut off from the session, which may now belong to someone else.
        Assert.Throws<InvalidOperationException>(() => reader.Read());
        int requests = server.RequestIds.Count;
        reader.Dispose();
        Assert.Equal(requests, server.RequestIds.Count);
    }

    [Fact]
    public async Task UnexpectedReplyBreaksTheSessionAndKeepsItOutOfThePool()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await OpenAsync(server);
        server.NextReplyIdOverride = 0x2801;

        using var cmd = connection.CreateCommand();
        cmd.CommandText = "UPDATE T SET N = 1";
        var ex = Assert.Throws<InvalidDataException>(() => cmd.ExecuteNonQuery());
        Assert.Contains("0x2801", ex.Message);

        connection.Close();
        Assert.Equal(0, IdleSessions(connection));
    }

    [Fact]
    public async Task ConcurrentUseOfOneConnectionIsRefusedNotInterleaved()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await OpenAsync(server);
        server.HoldReplies = new TaskCompletionSource();

        using var first = connection.CreateCommand();
        first.CommandText = "UPDATE T SET N = 1";
        var running = Task.Run(() => first.ExecuteNonQuery());
        while (server.RequestIds.Count == 0) await Task.Delay(5);

        using var second = connection.CreateCommand();
        second.CommandText = "UPDATE T SET N = 2";
        var ex = Assert.Throws<InvalidOperationException>(() => second.ExecuteNonQuery());
        Assert.Contains("busy", ex.Message);

        server.HoldReplies.SetResult();
        server.HoldReplies = null;
        await running;
        Assert.Equal(new[] { "UPDATE T SET N = 1" }, server.ExecutedSql);
    }

    [Fact]
    public async Task CancellingWhileAReplyIsOutstandingBreaksTheSession()
    {
        using var server = new FakeDatabaseServer();
        server.Blocks.Enqueue(new RowBlock(new[] { 1 }));
        using var connection = await OpenAsync(server);

        using var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT N FROM T";
        using var reader = cmd.ExecuteReader();
        Assert.True(reader.Read());

        server.HoldReplies = new TaskCompletionSource();
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(50));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => reader.ReadAsync(cts.Token));
        server.HoldReplies.SetResult();

        connection.Close();
        Assert.Equal(0, IdleSessions(connection));
    }

    [Fact]
    public async Task SqlTextAndPacketsStayOutOfTheLogUnlessAskedFor()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await OpenAsync(server);
        var log = new List<string>();
        var (level, action, sensitive) = (SharpSeries.Logging.Db2Logger.Level, SharpSeries.Logging.Db2Logger.LogAction, SharpSeries.Logging.Db2Logger.IncludeSensitiveData);
        try
        {
            SharpSeries.Logging.Db2Logger.Level = SharpSeries.Logging.Db2LogLevel.Trace;
            SharpSeries.Logging.Db2Logger.LogAction = (_, m) => { lock (log) log.Add(m); };

            using var cmd = connection.CreateCommand();
            cmd.CommandText = "UPDATE T SET CARD = ?";
            cmd.Parameters.Add(new Db2Parameter { Value = "4111111111111111" });
            cmd.ExecuteNonQuery();

            string text;
            lock (log) text = string.Join("\n", log);
            Assert.DoesNotContain("4111111111111111", text);
            Assert.DoesNotContain("UPDATE", text);
            Assert.DoesNotContain(connection.ConnectionString, text);

            SharpSeries.Logging.Db2Logger.IncludeSensitiveData = true;
            cmd.ExecuteNonQuery();
            lock (log) text = string.Join("\n", log);
            Assert.Contains("UPDATE T SET CARD = ?", text);
            // The value is bound, never part of the statement text.
            Assert.DoesNotContain("4111111111111111", text);
        }
        finally
        {
            (SharpSeries.Logging.Db2Logger.Level, SharpSeries.Logging.Db2Logger.LogAction, SharpSeries.Logging.Db2Logger.IncludeSensitiveData) = (level, action, sensitive);
        }
    }

    [Fact]
    public async Task NoRequestNamesAnSqlPackage()
    {
        // A named package that exists but was made by CRTSQLPKG fails cursor opens with
        // SQL0827, so by default no request may carry package code points or names.
        using var server = new FakeDatabaseServer();
        server.Blocks.Enqueue(new RowBlock(new[] { 1 }, 2, 700));
        using var connection = await OpenAsync(server);

        ReadAll(connection);
        using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "UPDATE T SET N = 1";
            cmd.ExecuteNonQuery();
        }
        using (var tx = connection.BeginTransaction()) tx.Rollback();

        byte[] qzdapkg = SharpSeries.Encoding.CcsidConverter.GetBytes(37, "QZDAPKG");
        byte[] qgpl = SharpSeries.Encoding.CcsidConverter.GetBytes(37, "QGPL");
        foreach (var request in server.Requests)
        {
            var cps = DatabaseRequestGoldenTests.CodePoints(request, request.Length);
            Assert.DoesNotContain((ushort)0x3804, cps);
            Assert.DoesNotContain((ushort)0x3801, cps);
            Assert.Equal(-1, request.AsSpan().IndexOf(qzdapkg));
            Assert.Equal(-1, request.AsSpan().IndexOf(qgpl));
        }
    }

    [Theory]
    [InlineData("UPDATE T SET N = 1")]
    [InlineData("CALL MYLIB.MYPROC()")]
    [InlineData("SELECT * FROM FINAL TABLE (INSERT INTO T VALUES (1))")]
    public async Task ReadOnlyConnectionRefusesStatementsThatChangeDataThroughExecuteReader(string sql)
    {
        using var server = new FakeDatabaseServer();
        using var connection = await OpenAsync(server, "Read Only=true");
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;

        var ex = Assert.Throws<InvalidOperationException>(() => cmd.ExecuteReader());
        Assert.Contains("read-only", ex.Message);
        Assert.Throws<InvalidOperationException>(() => cmd.ExecuteScalar());
        Assert.Empty(server.Requests);
    }

    [Fact]
    public async Task ReadOnlyConnectionStillRunsQueries()
    {
        using var server = new FakeDatabaseServer();
        server.Blocks.Enqueue(new RowBlock(new[] { 7 }));
        using var connection = await OpenAsync(server, "Read Only=true");
        Assert.Equal(new[] { 7 }, ReadAll(connection));
    }

    [Fact]
    public async Task CommandTimeoutStopsWaitingAndThrowsTimeoutException()
    {
        var grace = Db2Command.CancelGrace;
        Db2Command.CancelGrace = TimeSpan.FromMilliseconds(100);
        try
        {
            using var server = new FakeDatabaseServer();
            using var connection = await OpenAsync(server);
            server.HoldReplies = new TaskCompletionSource();

            using var cmd = connection.CreateCommand();
            cmd.CommandText = "UPDATE T SET N = 1";
            cmd.CommandTimeout = 1;
            var watch = System.Diagnostics.Stopwatch.StartNew();
            await Assert.ThrowsAsync<TimeoutException>(() => cmd.ExecuteNonQueryAsync());
            Assert.InRange(watch.Elapsed, TimeSpan.FromSeconds(0.9), TimeSpan.FromSeconds(10));
            server.HoldReplies.SetResult();

            // The fake server cannot take a cancel, so the wait was abandoned: the session
            // may hold a late reply and must not be pooled.
            connection.Close();
            Assert.Equal(0, IdleSessions(connection));
        }
        finally
        {
            Db2Command.CancelGrace = grace;
        }
    }

    [Fact]
    public async Task CancellingTheTokenOfAnExecuteThrowsOperationCanceled()
    {
        var grace = Db2Command.CancelGrace;
        Db2Command.CancelGrace = TimeSpan.FromMilliseconds(100);
        try
        {
            using var server = new FakeDatabaseServer();
            using var connection = await OpenAsync(server);
            server.HoldReplies = new TaskCompletionSource();

            using var cmd = connection.CreateCommand();
            cmd.CommandText = "SELECT N FROM T";
            using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(50));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cmd.ExecuteReaderAsync(cts.Token));
            server.HoldReplies.SetResult();
        }
        finally
        {
            Db2Command.CancelGrace = grace;
        }
    }

    [Fact]
    public async Task CancelWithNothingRunningDoesNothing()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await OpenAsync(server);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = "UPDATE T SET N = 1";
        cmd.Cancel();
        cmd.ExecuteNonQuery();
        Assert.Equal(new[] { "UPDATE T SET N = 1" }, server.ExecutedSql);
    }

    [Fact]
    public async Task PrepareChecksTheParametersWithoutRunningAnything()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await OpenAsync(server);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = "UPDATE T SET N = ? WHERE N = ?";
        var p = cmd.CreateParameter(); p.Value = 1; cmd.Parameters.Add(p);
        Assert.Throws<InvalidOperationException>(() => cmd.Prepare());
        Assert.Empty(server.Requests);
    }

    [Fact]
    public async Task SchemaTableDescribesTheColumnsAndDataTableLoadWorks()
    {
        using var server = new FakeDatabaseServer();
        server.Blocks.Enqueue(new RowBlock(new[] { 4, 5 }));
        using var connection = await OpenAsync(server);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT N FROM T";
        using var reader = cmd.ExecuteReader();

        var schema = reader.GetSchemaTable()!;
        var row = Assert.Single(schema.Rows.Cast<DataRow>());
        Assert.Equal("N", row["ColumnName"]);
        Assert.Equal(0, row["ColumnOrdinal"]);
        Assert.Equal(typeof(int), row["DataType"]);
        Assert.Equal("INTEGER", row["DataTypeName"]);
        Assert.Equal(4, row["ColumnSize"]);

        var table = new DataTable();
        table.Load(reader);
        Assert.Equal(new[] { 4, 5 }, table.Rows.Cast<DataRow>().Select(r => (int)r["N"]));
        table.Rows[0]["N"] = 9; // loaded columns stay editable
    }
}
