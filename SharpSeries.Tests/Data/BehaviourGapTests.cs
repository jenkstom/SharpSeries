using System.Buffers.Binary;
using SharpSeries.Data;
using SharpSeries.Encoding;
using SharpSeries.HostServer;
using SharpSeries.Pool;
using SharpSeries.Tests.HostServer;

namespace SharpSeries.Tests.Data;

/// <summary>Errors, session state, packages and fetch timeouts.</summary>
[Collection("Session timing")]
public class BehaviourGapTests
{
    // ---- Errors carry the server's diagnostics ----

    private static byte[] Text(ushort cp, string text, bool lengthPrefixed)
    {
        byte[] t = CcsidConverter.GetBytes(37, text);
        int head = lengthPrefixed ? 4 : 2;
        byte[] block = new byte[6 + head + t.Length];
        BinaryPrimitives.WriteInt32BigEndian(block, block.Length);
        BinaryPrimitives.WriteUInt16BigEndian(block.AsSpan(4), cp);
        BinaryPrimitives.WriteUInt16BigEndian(block.AsSpan(6), 37);
        if (lengthPrefixed) BinaryPrimitives.WriteUInt16BigEndian(block.AsSpan(8), (ushort)t.Length);
        t.CopyTo(block, 6 + head);
        return block;
    }

    private static byte[] SqlCa(int sqlCode, string sqlState)
    {
        byte[] block = new byte[6 + 136];
        BinaryPrimitives.WriteInt32BigEndian(block, block.Length);
        BinaryPrimitives.WriteUInt16BigEndian(block.AsSpan(4), 0x3807);
        BinaryPrimitives.WriteInt32BigEndian(block.AsSpan(6 + 12), sqlCode);
        CcsidConverter.GetBytes(37, sqlState).CopyTo(block, 6 + 131);
        return block;
    }

    [Fact]
    public void ErrorRepliesBecomeDb2ExceptionsWithSqlStateAndText()
    {
        byte[] reply = FakeDatabaseServer.Reply(2, -204,
            Text(0x3801, "SQL0204", lengthPrefixed: false),
            Text(0x3802, "NOSUCH in TOM type *FILE not found.", lengthPrefixed: true),
            Text(0x3803, "Cause . . . : NOSUCH was not found.", lengthPrefixed: true),
            SqlCa(-204, "42704"));
        var ex = Assert.Throws<Db2Exception>(() => new DbReply(reply).ThrowIfError("SQL prepare"));
        Assert.Equal(-204, ex.SqlCode);
        Assert.Equal("42704", ex.SqlState);
        Assert.Equal("SQL0204", ex.MessageId);
        Assert.Contains("NOSUCH in TOM type *FILE not found.", ex.Message);
        Assert.Contains("Cause", ex.SecondLevelText);
        Assert.False(ex.IsTransient);
    }

    [Fact]
    public void LockTimeoutsAreTransient()
    {
        var ex = Assert.Throws<Db2Exception>(() => new DbReply(FakeDatabaseServer.Reply(2, -913, SqlCa(-913, "57033"))).ThrowIfError("SQL execute"));
        Assert.True(ex.IsTransient);
    }

    // ---- Session state that must not follow a pooled session ----

    [Theory]
    [InlineData("SET SCHEMA LIB1", true)]
    [InlineData("set path = LIB1, QSYS2", true)]
    [InlineData("SET CURRENT DEGREE = 'ANY'", true)]
    [InlineData("SET MYVAR = 5", true)]
    [InlineData("CALL QSYS2.QCMDEXC('ADDLIBLE LIB1')", true)]
    [InlineData("DECLARE GLOBAL TEMPORARY TABLE T (N INT)", true)]
    [InlineData("CREATE TABLE QTEMP.T (N INT)", true)]
    [InlineData("SET TRANSACTION ISOLATION LEVEL CS", false)]
    [InlineData("SELECT 'SET SCHEMA X' FROM T", false)]
    [InlineData("UPDATE T SET N = 1", false)]
    [InlineData("SELECT * FROM QTEMP.T", false)]
    [InlineData("-- SET SCHEMA X\nSELECT 1 FROM T", false)]
    public void SessionChangingStatementsAreRecognised(string sql, bool changes)
    {
        Assert.Equal(changes, SessionState.Changes(sql));
    }

    [Fact]
    public async Task ASessionWhoseSchemaChangedIsNotPooled()
    {
        using var server = new FakeDatabaseServer();
        using var connection = await DatabaseFlowTests.OpenAsync(server);
        using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "SET SCHEMA OTHER";
            cmd.ExecuteNonQuery();
        }
        connection.Close();
        Assert.Equal(0, HostServerConnectionPool<HostServerConnectionManager>.IdleCount(connection.ConnectionString));
    }

    // ---- Extended dynamic ----

    [Fact]
    public void PackageNamesGetJtopenStyleSuffixes()
    {
        var b = new Db2ConnectionStringBuilder { ConnectionString = "Server=s;Extended Dynamic=true;Package=MyApplication;Package Library=tom" };
        var package = b.SqlPackage!;
        Assert.Equal("MYAPPL", package.Name[..6]);
        Assert.Equal(10, package.Name.Length);
        Assert.Equal("TOM", package.Library);

        var system = new Db2ConnectionStringBuilder { ConnectionString = "Server=s;Extended Dynamic=true;Package=MyApplication;Naming=System" };
        Assert.NotEqual(package.Name, system.SqlPackage!.Name);
        Assert.Equal("QGPL", system.SqlPackage!.Library);

        Assert.Null(new Db2ConnectionStringBuilder { ConnectionString = "Server=s;Package=X" }.SqlPackage);
        Assert.Throws<ArgumentException>(() => new Db2ConnectionStringBuilder { ConnectionString = "Server=s;Extended Dynamic=true" }.SqlPackage);
    }

    [Theory]
    [InlineData("SELECT * FROM T WHERE A = ?", true, false, true)]
    [InlineData("SELECT * FROM T", false, false, false)]
    [InlineData("SELECT * FROM T", false, true, true)]
    [InlineData("INSERT INTO T SELECT * FROM U", false, false, true)]
    [InlineData("DECLARE GLOBAL TEMPORARY TABLE X (A INT)", false, true, false)]
    [InlineData("UPDATE T SET A = 1 WHERE CURRENT OF C1", true, false, false)]
    public void PackageCriteriaFollowJtopen(string sql, bool markers, bool select, bool expected)
    {
        Assert.Equal(expected, SessionState.BelongsInPackage(sql, markers, select));
    }

    // ---- CommandTimeout covers later fetches ----

    [Fact]
    public async Task CommandTimeoutAppliesToLaterFetches()
    {
        var grace = Db2Command.CancelGrace;
        Db2Command.CancelGrace = TimeSpan.FromMilliseconds(100);
        try
        {
            using var server = new FakeDatabaseServer();
            server.Blocks.Enqueue(new RowBlock(new[] { 1 }));
            using var connection = await DatabaseFlowTests.OpenAsync(server);
            using var cmd = connection.CreateCommand();
            cmd.CommandText = "SELECT N FROM T";
            cmd.CommandTimeout = 1;
            using var reader = cmd.ExecuteReader();
            Assert.True(reader.Read());

            server.HoldReplies = new TaskCompletionSource();
            var watch = System.Diagnostics.Stopwatch.StartNew();
            Assert.Throws<TimeoutException>(() => reader.Read());
            Assert.InRange(watch.Elapsed, TimeSpan.FromSeconds(0.9), TimeSpan.FromSeconds(10));
            server.HoldReplies.SetResult();
        }
        finally
        {
            Db2Command.CancelGrace = grace;
        }
    }

    // ---- TLS settings ----

    [Fact]
    public void EncryptKeysMapToTlsOptions()
    {
        Assert.Null(new Db2ConnectionStringBuilder { ConnectionString = "Server=s" }.TlsOptions);
        var tls = new Db2ConnectionStringBuilder { ConnectionString = "Server=s;SSL=true;TrustServerCertificate=yes" }.TlsOptions;
        Assert.NotNull(tls);
        Assert.True(tls!.TrustServerCertificate);
        Assert.Throws<ArgumentException>(() => new Db2ConnectionStringBuilder { ConnectionString = "Server=s;Encrypt=maybe" }.Encrypt);
    }
}
