// This file is a derivative work of JTOpen (DatabaseConnection.java, JDServerRowCache.java,
// JDTransactionManager.java) and JTOpenLite (HostServerConnection.java, SignonConnection.java).
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 2011-2012 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.
// This file has been modified from the original.

using System.Buffers.Binary;
using System.Data;
using SharpSeries.Encoding;
using SharpSeries.Logging;

namespace SharpSeries.HostServer;

/// <summary>
/// Manages the low-level SQL conversation with the IBM i Database Host Server (QZDASOINIT).
/// Connection establishment, the Server Mapper lookup, and the cryptographic sign-on
/// sequence are handled by <see cref="HostServerSessionBase"/>; this class layers the
/// the database server's SQL requests (statements, cursors, transactions) on top.
/// </summary>
/// <remarks>
/// Outside a transaction every statement is committed as soon as it succeeds (auto-commit).
/// <see cref="BeginTransactionAsync"/> starts a unit of work at the requested isolation
/// level (SET TRANSACTION) and stops the automatic commits until
/// <see cref="CommitTransactionAsync"/> or <see cref="RollbackTransactionAsync"/>.
/// </remarks>
public class HostServerConnectionManager : HostServerSessionBase
{
    /// <summary>Host-server identifier for the SQL database server ("as-database").</summary>
    public const ushort DatabaseServerId = 0xE004;

    /// <summary>Function ID of the Fetch request (JTOpen DBSQLRequestDS.FUNCTIONID_FETCH).</summary>
    public const ushort FetchRequestId = 0x180B;

    // Fetch scroll option "next" (JTOpen DBSQLRequestDS.FETCH_NEXT).
    private const short FetchNext = 0x0000;

    // Upper bound on the rows requested per block, and the target size of one block.
    private const int MaxBlockingFactor = 256;
    private const int TargetBlockBytes = 256 * 1024;

    // Counters to ensure unique IDs for statements and cursors per connection session
    private int _statementCounter;

    // RPBs that exist on the server, with the name of the cursor still open on each
    // (null once it is closed). Lets Close release whatever readers left behind.
    private readonly Dictionary<int, string?> _liveRpbs = new();

    /// <summary>Function ID of the Set SQL Attributes request (JTOpen DBSQLAttributesDS).</summary>
    public const ushort SetAttributesRequestId = 0x1F80;

    // Date and time formats requested at connect (JTOpen JDProperties choice indexes).
    private const short DateFormatIso = 5;
    private const short TimeFormatIso = 2;

    protected override ushort ServerId => DatabaseServerId;
    protected override string ServiceName => "as-database";
    protected override int FallbackPort => 8471;

    /// <summary>
    /// True while an explicit transaction is active on this session. Statements then run
    /// under commitment control and are not committed until the transaction ends.
    /// </summary>
    public bool InTransaction { get; private set; }

    /// <summary>
    /// Signs on to the database host server on <paramref name="port"/>, or on the port
    /// the Server Mapper names when it is 0.
    /// </summary>
    public Task ConnectAndAuthenticateAsync(string host, int port, string user, string password, CancellationToken cancellationToken = default)
    {
        Port = port;
        return ConnectAndAuthenticateAsync(host, user, password, cancellationToken);
    }

    /// <summary>Session settings sent at connect (naming, default schema, database). Set before connecting.</summary>
    public ConnectOptions Options { get; set; } = ConnectOptions.Default;

    /// <summary>
    /// Signs on, then sets the connection attributes (see <see cref="WriteConnectAttributes"/>):
    /// ISO date and time formats, super extended data formats and the client's supported
    /// types. It also learns the server job's name, which cancelling a statement needs.
    /// </summary>
    public override async Task ConnectAndAuthenticateAsync(string host, string user, string password, CancellationToken cancellationToken = default)
    {
        await base.ConnectAndAuthenticateAsync(host, user, password, cancellationToken).ConfigureAwait(false);

        byte[] packet = WriteConnectAttributes(Options);
        await SendPacketAsync(packet, cancellationToken).ConfigureAwait(false);
        var reply = await ReceiveReplyAsync(0x2800, cancellationToken).ConfigureAwait(false);
        var (errorClass, rc) = ReadReturnCode(reply);
        if (errorClass != 0 && rc < 0)
            throw new InvalidOperationException($"Setting the connection attributes failed. Return code class: {errorClass}, return code: {rc}");

        ServerAttributes = ParseServerAttributes(reply);

        // The server answers an unknown database name by staying on the system database.
        if (Options.DatabaseName is { Length: > 0 } wanted && ServerAttributes is { } attributes
            && !string.Equals(attributes.RelationalDatabaseName, wanted.Trim(), StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException(
                $"The server has no relational database named '{wanted}' (it connected to '{attributes.RelationalDatabaseName}'). Check Database in the connection string; WRKRDBDIRE lists the names.");
        }
    }

    /// <summary>What the server reported about itself at connect; null if it reported nothing.</summary>
    public ServerAttributes? ServerAttributes { get; private set; }

    /// <summary>
    /// The server job running this session's SQL, as the 26-character qualified job name
    /// (name, user, number, each blank padded). Null if the server did not report it.
    /// Used to cancel a running statement from a second connection.
    /// </summary>
    public string? ServerJobIdentifier => ServerAttributes?.JobIdentifier;

    /// <summary>
    /// Reads the server attributes (0x3804) of a reply, with the layout of JTOpen's
    /// DBReplyServerAttributes. The attributes start after LL (4), CP (2) and a CCSID (2).
    /// Verified live: functional level "V7R5M0...", job "QZDASOINITQUSER     nnnnnn".
    /// </summary>
    public static ServerAttributes? ParseServerAttributes(byte[] reply)
    {
        for (int offset = 40; offset + 6 <= reply.Length;)
        {
            int ll = BinaryPrimitives.ReadInt32BigEndian(reply.AsSpan(offset, 4));
            if (ll < 6 || ll > reply.Length - offset) return null;
            if (BinaryPrimitives.ReadUInt16BigEndian(reply.AsSpan(offset + 4, 2)) == 0x3804 && ll >= 8 + 88 + 26)
            {
                int a = offset + 8;
                string Text(int start, int length) => CcsidConverter.GetString(37, reply.AsSpan(a + start, length));
                return new ServerAttributes(
                    FunctionalLevel: Text(50, 10).Trim(),
                    RelationalDatabaseName: Text(60, 18).Trim(),
                    JobIdentifier: Text(88, 26));
            }
            offset += ll;
        }
        return null;
    }

    /// <summary>Reads only the server job identifier from a reply's server attributes.</summary>
    public static string? ParseServerJobIdentifier(byte[] reply) => ParseServerAttributes(reply)?.JobIdentifier;

    /// <summary>Function ID of the Cancel request (JTOpen DBSQLRequestDS.FUNCTIONID_CANCEL).</summary>
    public const ushort CancelRequestId = 0x1818;

    /// <summary>
    /// Formats a Cancel (0x1818) request for the statement running in another server job,
    /// identified by its 26-character job identifier (0x3826), as JTOpen sends it.
    /// </summary>
    public static void WriteCancel(Memory<byte> buffer, string jobIdentifier, out int length)
    {
        byte[] job = CcsidConverter.GetBytes(37, jobIdentifier.PadRight(26).Substring(0, 26));
        length = 40 + 10 + job.Length;
        WriteHostServerEnvelope(buffer, DatabaseServerId, (uint)length, templateLength: 20, CancelRequestId, correlation: 1);
        var span = buffer.Span;
        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(20, 4), 0x80000000); // ORS: RETURN_DATA
        span.Slice(24, 14).Clear();
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(38, 2), 1);
        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(40, 4), (uint)(10 + job.Length));
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(44, 2), 0x3826);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(46, 2), 37);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(48, 2), (ushort)job.Length);
        job.CopyTo(span.Slice(50));
    }

    /// <summary>
    /// Asks the server to cancel whatever statement is running in job
    /// <paramref name="jobIdentifier"/>. Sent on a separate session: the session running
    /// the statement is busy waiting for its reply, which then reports the cancel.
    /// </summary>
    public async Task CancelJobStatementAsync(string jobIdentifier, CancellationToken cancellationToken = default)
    {
        byte[] packet = new byte[40 + 10 + 26];
        WriteCancel(packet, jobIdentifier, out int length);
        await SendPacketAsync(packet.AsMemory(0, length), cancellationToken).ConfigureAwait(false);
        var reply = await ReceiveReplyAsync(0x2800, cancellationToken).ConfigureAwait(false);
        var (errorClass, rc) = ReadReturnCode(reply);
        if (errorClass != 0 && rc < 0)
            throw new InvalidOperationException($"Cancel failed. Return code class: {errorClass}, return code: {rc}");
    }

    /// <summary>Length of the Set SQL Attributes request sent at connect with default options.</summary>
    public const int ConnectAttributesPacketLength = 40 + 8 + 8 + 7 + 10 + 8;

    /// <summary>Use super extended data formats (0x3821 = 0xF2), as JTOpen does from V5R4.</summary>
    public const byte SuperExtendedFormats = 0xF2;

    /// <summary>
    /// Client support information (0x3825), JTOpen's value for servers after V7R4: the
    /// client handles 128-byte column names and the BOOLEAN type.
    /// </summary>
    public const uint ClientSupportInformation = 0xF6000000;

    /// <summary>
    /// Formats the Set SQL Attributes (0x1F80) request sent at connect, asking for the
    /// server attributes (which name the server job, needed to cancel) and setting:
    /// <list type="bullet">
    /// <item>ISO date (0x3807) and time (0x3809) formats. Otherwise DATE and TIME values
    /// arrive in the job's format, which may be a two-digit-year *MDY.</item>
    /// <item>Super extended data formats (0x3821). With the original formats the server
    /// describes DECFLOAT columns with a slot larger than the one it fills, so rows after
    /// a DECFLOAT column are misread (verified on V7R5).</item>
    /// <item>Client support information (0x3825). Without it the server refuses queries
    /// returning BOOLEAN (SQL0101) or sends BOOLEAN as CHAR.</item>
    /// <item>Naming convention (0x380C): 0 = SQL, 1 = system.</item>
    /// <item>When set, the default schema (0x380F) and the relational database name
    /// (0x3826, 18 characters), as JTOpen sends its "libraries" and "database name".</item>
    /// </list>
    /// </summary>
    public static byte[] WriteConnectAttributes(ConnectOptions options)
    {
        byte[]? schema = options.DefaultSchema is { Length: > 0 } s ? CcsidConverter.GetBytes(37, s) : null;
        byte[]? rdb = options.DatabaseName is { Length: > 0 } d ? CcsidConverter.GetBytes(37, d.ToUpperInvariant().PadRight(18)) : null;
        if (rdb != null && rdb.Length != 18)
            throw new ArgumentException($"Database (RDB) names are at most 18 characters: '{options.DatabaseName}'.");

        int length = ConnectAttributesPacketLength + (schema == null ? 0 : 10 + schema.Length) + (rdb == null ? 0 : 26);
        byte[] buffer = new byte[length];
        WriteHostServerEnvelope(buffer, DatabaseServerId, (uint)length, templateLength: 20, SetAttributesRequestId, correlation: 1);
        var span = buffer.AsSpan();
        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(20, 4), 0x81000000); // ORS: RETURN_DATA | SERVER_ATTRIBUTES
        span.Slice(24, 16).Clear();                                            // handles 0: connection level
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(38, 2), (ushort)(5 + (schema == null ? 0 : 1) + (rdb == null ? 0 : 1)));

        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(40, 4), 8);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(44, 2), 0x3807);
        BinaryPrimitives.WriteInt16BigEndian(span.Slice(46, 2), DateFormatIso);

        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(48, 4), 8);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(52, 2), 0x3809);
        BinaryPrimitives.WriteInt16BigEndian(span.Slice(54, 2), TimeFormatIso);

        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(56, 4), 7);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(60, 2), 0x3821);
        span[62] = SuperExtendedFormats;

        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(63, 4), 10);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(67, 2), 0x3825);
        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(69, 4), ClientSupportInformation);

        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(73, 4), 8);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(77, 2), 0x380C);
        BinaryPrimitives.WriteInt16BigEndian(span.Slice(79, 2), (short)(options.SystemNaming ? 1 : 0));

        int offset = 81;
        if (schema != null)
        {
            // Variable-length string: CCSID, length, text.
            BinaryPrimitives.WriteUInt32BigEndian(span.Slice(offset, 4), (uint)(10 + schema.Length));
            BinaryPrimitives.WriteUInt16BigEndian(span.Slice(offset + 4, 2), 0x380F);
            BinaryPrimitives.WriteUInt16BigEndian(span.Slice(offset + 6, 2), 37);
            BinaryPrimitives.WriteUInt16BigEndian(span.Slice(offset + 8, 2), (ushort)schema.Length);
            schema.CopyTo(span.Slice(offset + 10));
            offset += 10 + schema.Length;
        }
        if (rdb != null)
        {
            // Fixed-length string: CCSID, then the name padded to 18.
            BinaryPrimitives.WriteUInt32BigEndian(span.Slice(offset, 4), 26);
            BinaryPrimitives.WriteUInt16BigEndian(span.Slice(offset + 4, 2), 0x3826);
            BinaryPrimitives.WriteUInt16BigEndian(span.Slice(offset + 6, 2), 37);
            rdb.CopyTo(span.Slice(offset + 8));
        }
        return buffer;
    }

    /// <summary>
    /// Picks the next statement / RPB number: 1 to 32767, wrapping, never one whose RPB
    /// still exists on the server.
    /// </summary>
    private int NextStatementId()
    {
        for (int attempts = 0; attempts < short.MaxValue; attempts++)
        {
            _statementCounter = _statementCounter % short.MaxValue + 1;
            if (!_liveRpbs.ContainsKey(_statementCounter))
                return _statementCounter;
        }
        throw new InvalidOperationException("Too many statements are open on this connection.");
    }

    /// <summary>
    /// Creates the Request Parameter Block for a statement and records it as live.
    /// </summary>
    private async Task CreateRpbAsync(int rpbId, string stmtName, string cursorName, CancellationToken cancellationToken)
    {
        byte[] p0 = new byte[8192];
        QueryExecutor.WriteCreateRpb(p0, rpbId, stmtName, cursorName, out int len0);
        await SendPacketAsync(p0.AsMemory(0, len0), cancellationToken).ConfigureAwait(false);
        var reply = await ReceiveReplyAsync(0x2800, cancellationToken).ConfigureAwait(false);
        var (errorClass, rc) = ReadReturnCode(reply);
        if (errorClass != 0 && rc < 0)
            throw new InvalidOperationException($"Creating the statement on the server failed. Return code class: {errorClass}, return code: {rc}");
        _liveRpbs[rpbId] = null;
    }

    /// <summary>
    /// Closes every cursor and deletes every RPB still open on the session, for example
    /// readers that were never closed. Called before the session goes back to the pool.
    /// </summary>
    public async Task ReleaseStatementsAsync(CancellationToken cancellationToken = default)
    {
        foreach (var (rpbId, cursorName) in _liveRpbs.ToList())
        {
            if (cursorName != null)
                await CloseCursorAsync(cursorName, rpbId, cancellationToken).ConfigureAwait(false);
            await DeleteRpbAsync(rpbId, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>Number of statements (RPBs) currently allocated on the server.</summary>
    public int OpenStatementCount => _liveRpbs.Count;

    /// <summary>
    /// Issues a hard COMMIT against the active connection.
    /// </summary>
    public async Task CommitAsync(CancellationToken cancellationToken = default)
    {
        byte[] p = new byte[40];
        WriteHostServerEnvelope(p, 40, 0x1807); // 0x1807 Action: Commit
        BinaryPrimitives.WriteUInt32BigEndian(p.AsSpan(20, 4), 0x80000000);
        await SendPacketAsync(p, cancellationToken).ConfigureAwait(false);

        var reply = await ReceiveReplyAsync(0x2800, cancellationToken).ConfigureAwait(false);
        var (errorClass, rc) = ReadReturnCode(reply);
        if (errorClass != 0 && rc < 0)
            throw new InvalidOperationException($"COMMIT failed. Return code class: {errorClass}, return code: {rc}");
    }

    /// <summary>
    /// Issues a hard ROLLBACK against the active connection.
    /// </summary>
    public async Task RollbackAsync(CancellationToken cancellationToken = default)
    {
        byte[] p = new byte[40];
        WriteHostServerEnvelope(p, 40, 0x1808); // 0x1808 Action: Rollback
        BinaryPrimitives.WriteUInt32BigEndian(p.AsSpan(20, 4), 0x80000000);
        await SendPacketAsync(p, cancellationToken).ConfigureAwait(false);

        var reply = await ReceiveReplyAsync(0x2800, cancellationToken).ConfigureAwait(false);
        var (errorClass, rc) = ReadReturnCode(reply);
        if (errorClass != 0 && rc < 0)
            throw new InvalidOperationException($"ROLLBACK failed. Return code class: {errorClass}, return code: {rc}");
    }

    /// <summary>
    /// Maps an ADO.NET isolation level to the Db2 for i commitment control keyword used by
    /// SET TRANSACTION ISOLATION LEVEL (JTOpen JDTransactionManager.mapLevelToCommitMode).
    /// </summary>
    public static string MapIsolationLevel(IsolationLevel isolationLevel) => isolationLevel switch
    {
        IsolationLevel.ReadUncommitted => "CHG",
        IsolationLevel.Unspecified or IsolationLevel.ReadCommitted => "CS",
        IsolationLevel.RepeatableRead => "ALL",
        IsolationLevel.Serializable => "RR",
        _ => throw new NotSupportedException($"Isolation level {isolationLevel} is not supported by Db2 for i."),
    };

    /// <summary>
    /// Starts an explicit transaction: commits whatever auto-commit mode left open, then
    /// runs SET TRANSACTION ISOLATION LEVEL as the first statement of a new unit of work,
    /// and stops committing after each statement. Tables changed inside the transaction
    /// must be journaled, as for any IBM i commitment control.
    /// </summary>
    /// <remarks>
    /// On Db2 for i, SET TRANSACTION applies to the current unit of work only, so it must
    /// not be followed by a commit (that ends the unit of work and the isolation level with
    /// it). Ending the transaction with COMMIT or ROLLBACK returns the job to its default
    /// of no commitment control. Changing the level with Set SQL Attributes (0x1F80), as
    /// JTOpen does on V5R3+, was tried against a V7R5 system and rejected (class 7,
    /// rc -601) once any statement had run on the job.
    /// </remarks>
    public async Task BeginTransactionAsync(IsolationLevel isolationLevel, CancellationToken cancellationToken = default)
    {
        if (InTransaction)
            throw new InvalidOperationException("A transaction is already active on this connection.");

        string level = MapIsolationLevel(isolationLevel);
        await CommitAsync(cancellationToken).ConfigureAwait(false);
        await ExecuteStatementAsync($"SET TRANSACTION ISOLATION LEVEL {level}", autoCommit: false, cancellationToken).ConfigureAwait(false);
        InTransaction = true;
        Db2Logger.Debug($"[{nameof(HostServerConnectionManager)}] Transaction started at isolation level {level}.");
    }

    /// <summary>
    /// Commits the active transaction and returns the session to auto-commit mode.
    /// If the commit fails the transaction stays active so the caller can roll back.
    /// </summary>
    public async Task CommitTransactionAsync(CancellationToken cancellationToken = default)
    {
        if (!InTransaction)
            throw new InvalidOperationException("No transaction is active on this connection.");

        await CommitAsync(cancellationToken).ConfigureAwait(false);
        InTransaction = false;
    }

    /// <summary>
    /// Rolls back the active transaction and returns the session to auto-commit mode.
    /// The session leaves transaction mode even if the rollback request fails.
    /// </summary>
    public async Task RollbackTransactionAsync(CancellationToken cancellationToken = default)
    {
        if (!InTransaction)
            throw new InvalidOperationException("No transaction is active on this connection.");

        try
        {
            await RollbackAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            InTransaction = false;
        }
    }

    /// <summary>
    /// Executes a non-query SQL command (INSERT/UPDATE/DELETE).
    /// Outside a transaction the statement is committed on success and rolled back on
    /// failure. Inside a transaction neither happens: the caller decides.
    /// </summary>
    public Task<int> ExecuteSqlAsync(string sql, CancellationToken cancellationToken = default)
        => ExecuteStatementAsync(sql, autoCommit: !InTransaction, cancellationToken);

    private async Task<int> ExecuteStatementAsync(string sql, bool autoCommit, CancellationToken cancellationToken)
    {
        Db2Logger.Trace($"[{nameof(HostServerConnectionManager)}] Executing SQL (autoCommit={autoCommit}): {DescribeSql(sql)}");

        // Uniquely identify this statement to the database processor
        int id = NextStatementId();
        string stmtName = $"S{id:D6}";
        string cursorName = $"C{id:D6}";
        int rpbId = id;

        // Step 1: Create Request Parameter Block (RPB) (0x1D00)
        await CreateRpbAsync(rpbId, stmtName, cursorName, cancellationToken).ConfigureAwait(false);

        // Step 2: Prepare and Execute (0x180D)
        // Compiles and immediately executes the provided SQL.
        byte[] p1 = new byte[QueryExecutor.StatementBufferSize(sql)];
        QueryExecutor.WritePrepareAndExecute(p1, rpbId, sql, stmtName, out int len1);
        await SendPacketAsync(p1.AsMemory(0, len1), cancellationToken).ConfigureAwait(false);

        // Listen for the combined result envelope
        var reply = await ReceiveReplyWithBodyAsync(0x2800, cancellationToken).ConfigureAwait(false)
            ?? throw new InvalidOperationException("Host Server dropped the connection during SQL execute.");

        var (rcClass, rc) = ReadReturnCode(reply);
        Db2Logger.Debug($"[{nameof(HostServerConnectionManager)}] Execute reply: class={rcClass}, rc={rc}");

        // The statement is finished with: free its RPB (and prepared statement) on the server.
        await DeleteRpbAsync(rpbId, cancellationToken).ConfigureAwait(false);

        if (rcClass != 0 && rc < 0)
        {
            // In auto-commit mode, release whatever the failed statement locked.
            // Inside a transaction the caller decides whether to roll back.
            if (autoCommit)
                await RollbackAsync(cancellationToken).ConfigureAwait(false);
            throw new InvalidOperationException($"SQL Execute failed. Return code class: {rcClass}, return code: {rc}");
        }

        if (autoCommit)
            await CommitAsync(cancellationToken).ConfigureAwait(false);

        // Delegate to executor tools to tease apart the network payload and discover row-count offsets
        return QueryExecutor.ParseUpdateCount(reply);
    }

    /// <summary>
    /// Executes a SQL Select query, parses columns definitions, and fetches the first block of data rows.
    /// Further blocks are read with <see cref="FetchNextBlockAsync"/> until
    /// <see cref="QueryResult.IsLastBlock"/> is set.
    /// </summary>
    public async Task<QueryResult> OpenQueryAsync(string sql, CancellationToken cancellationToken = default)
    {
        Db2Logger.Trace($"[{nameof(HostServerConnectionManager)}] OpenQueryAsync called for SQL: {DescribeSql(sql)}");

        var result = new QueryResult();
        int id = NextStatementId();
        string stmtName = $"S{id:D6}";
        string cursorName = $"C{id:D6}";
        int rpbId = id;

        // Step 1: Create Request Parameter Block (RPB) (0x1D00)
        await CreateRpbAsync(rpbId, stmtName, cursorName, cancellationToken).ConfigureAwait(false);

        try
        {
            await PrepareAndOpenAsync(sql, result, rpbId, stmtName, cursorName, cancellationToken).ConfigureAwait(false);
            if (!result.CursorClosedByServer)
                _liveRpbs[rpbId] = cursorName;
        }
        catch (InvalidOperationException) when (!IsBroken)
        {
            // The server rejected the query: release the RPB before reporting it.
            await DeleteRpbAsync(rpbId, cancellationToken).ConfigureAwait(false);
            throw;
        }


        return result;
    }

    private async Task PrepareAndOpenAsync(string sql, QueryResult result, int rpbId, string stmtName, string cursorName, CancellationToken cancellationToken)
    {
        // Step 2: Prepare & Describe (0x1803)
        byte[] p1 = new byte[QueryExecutor.StatementBufferSize(sql)];
        QueryExecutor.WritePrepareRequest(p1, rpbId, sql, stmtName, out int len1);
        await SendPacketAsync(p1.AsMemory(0, len1), cancellationToken).ConfigureAwait(false);
        var reply1 = await ReceiveReplyWithBodyAsync(0x2800, cancellationToken).ConfigureAwait(false)
            ?? throw new InvalidOperationException("Host Server dropped the connection during SQL prepare.");

        var (prepClass, prepRc) = ReadReturnCode(reply1);
        Db2Logger.Debug($"[{nameof(HostServerConnectionManager)}] Prepare reply: class={prepClass}, rc={prepRc}");

        if (prepClass != 0 && prepRc < 0)
            throw new InvalidOperationException($"SQL Prepare failed. Return code class: {prepClass}, return code: {prepRc}");

        QueryExecutor.ParseFormatAndResults(reply1, result);

        // Step 3: Open Describe Fetch (0x180E)
        byte[] p2 = new byte[1024];
        QueryExecutor.WriteOpenDescribeFetch(p2, rpbId, cursorName, out int len2);
        await SendPacketAsync(p2.AsMemory(0, len2), cancellationToken).ConfigureAwait(false);
        var reply2 = await ReceiveReplyWithBodyAsync(0x2800, cancellationToken).ConfigureAwait(false)
            ?? throw new InvalidOperationException("Host Server dropped the connection during cursor open.");

        var (openClass, openRc) = ReadReturnCode(reply2);
        Db2Logger.Debug($"[{nameof(HostServerConnectionManager)}] Open reply: class={openClass}, rc={openRc}");

        var end = ClassifyBlockEnd(openClass, openRc);
        if (end == BlockEnd.Error)
            throw new InvalidOperationException($"SQL Open failed. Return code class: {openClass}, return code: {openRc}");

        QueryExecutor.ParseFormatAndResults(reply2, result);

        result.CursorName = cursorName;
        result.RpbId = rpbId;
        result.IsLastBlock = end != BlockEnd.More;
        result.CursorClosedByServer = end == BlockEnd.LastAndCursorClosed;
    }

    /// <summary>
    /// Fetches the next block of rows for an open cursor (Fetch, 0x180B), replacing the
    /// rows held in <paramref name="result"/>. Returns true when the block contains rows.
    /// Sets <see cref="QueryResult.IsLastBlock"/> once the server reports the end of data.
    /// </summary>
    public async Task<bool> FetchNextBlockAsync(QueryResult result, CancellationToken cancellationToken = default)
    {
        result.Rows.Clear();
        result.NullIndicators.Clear();

        if (result.IsLastBlock)
            return false;

        byte[] packet = new byte[FetchPacketLength];
        WriteFetch(packet, result.RpbId, BlockingFactorFor(result.RowSize), out int length);
        await SendPacketAsync(packet.AsMemory(0, length), cancellationToken).ConfigureAwait(false);

        var reply = await ReceiveReplyWithBodyAsync(0x2800, cancellationToken).ConfigureAwait(false)
            ?? throw new InvalidOperationException("Host Server dropped the connection during fetch.");

        var (errorClass, rc) = ReadReturnCode(reply);
        Db2Logger.Debug($"[{nameof(HostServerConnectionManager)}] Fetch reply: class={errorClass}, rc={rc}");

        var end = ClassifyBlockEnd(errorClass, rc);
        if (end == BlockEnd.Error)
            throw new InvalidOperationException($"SQL Fetch failed. Return code class: {errorClass}, return code: {rc}");

        QueryExecutor.ParseFormatAndResults(reply, result);

        if (end != BlockEnd.More || result.Rows.Count == 0)
            result.IsLastBlock = true;
        if (end == BlockEnd.LastAndCursorClosed)
        {
            result.CursorClosedByServer = true;
            if (_liveRpbs.ContainsKey(result.RpbId))
                _liveRpbs[result.RpbId] = null;
        }

        return result.Rows.Count > 0;
    }

    /// <summary>Total length of a Fetch request packet.</summary>
    public const int FetchPacketLength = 40 + 8 + 10;

    /// <summary>
    /// Formats a Fetch (0x180B) request for the cursor held by RPB <paramref name="rpbId"/>:
    /// fetch scroll option NEXT (0x380E) and a blocking factor (0x380C), as JTOpen
    /// JDServerRowCache.fetch() sends them. The reply carries result data only.
    /// </summary>
    public static void WriteFetch(Memory<byte> buffer, int rpbId, int blockingFactor, out int length)
    {
        length = FetchPacketLength;
        var span = buffer.Span;

        WriteHostServerEnvelope(buffer, DatabaseServerId, (uint)length, templateLength: 20, FetchRequestId, correlation: 1);

        // ORS bitmap: RETURN_DATA (0x80000000) | RESULT_DATA (0x04000000)
        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(20, 4), 0x84000000);
        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(24, 4), 0);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(28, 2), 1);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(30, 2), 1);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(32, 2), 0);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(34, 2), (ushort)rpbId); // The RPB owns the cursor
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(36, 2), 0);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(38, 2), 2); // Parameter count

        // 0x380E Fetch Scroll Option = NEXT
        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(40, 4), 8);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(44, 2), 0x380E);
        BinaryPrimitives.WriteInt16BigEndian(span.Slice(46, 2), FetchNext);

        // 0x380C Blocking Factor
        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(48, 4), 10);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(52, 2), 0x380C);
        BinaryPrimitives.WriteInt32BigEndian(span.Slice(54, 4), blockingFactor);
    }

    /// <summary>
    /// Rows to request per fetch: enough to fill about 256 KB, between 1 and 256 rows.
    /// </summary>
    public static int BlockingFactorFor(int rowSize)
        => Math.Clamp(TargetBlockBytes / Math.Max(rowSize, 1), 1, MaxBlockingFactor);

    /// <summary>How a cursor reply relates to the end of the result set.</summary>
    public enum BlockEnd
    {
        /// <summary>More rows may follow.</summary>
        More,
        /// <summary>This is the last block; the cursor is still open on the server.</summary>
        Last,
        /// <summary>This is the last block and the server has already closed the cursor.</summary>
        LastAndCursorClosed,
        /// <summary>The request failed.</summary>
        Error,
    }

    /// <summary>
    /// Classifies an open or fetch reply's error class and return code the way JTOpen does
    /// (AS400JDBCStatement / JDServerRowCache): class 1 / rc 100 and class 2 / rc 701 mean
    /// end of data, class 2 / rc 700 means end of data with the cursor already closed,
    /// and any other negative return code is an error. Positive codes are warnings.
    /// </summary>
    public static BlockEnd ClassifyBlockEnd(int errorClass, int returnCode)
    {
        if ((errorClass == 1 && returnCode == 100) || (errorClass == 2 && returnCode == 701))
            return BlockEnd.Last;
        if (errorClass == 2 && returnCode == 700)
            return BlockEnd.LastAndCursorClosed;
        if (errorClass != 0 && returnCode < 0)
            return BlockEnd.Error;
        return BlockEnd.More;
    }

    /// <summary>
    /// Reads the error class (bytes 34-35) and return code (bytes 36-39) of a reply.
    /// </summary>
    private static (int ErrorClass, int ReturnCode) ReadReturnCode(byte[] reply)
    {
        if (reply.Length < 40)
            throw new InvalidOperationException($"Host Server reply is too short ({reply.Length} bytes) to carry a return code.");
        return (BinaryPrimitives.ReadUInt16BigEndian(reply.AsSpan(34, 2)), BinaryPrimitives.ReadInt32BigEndian(reply.AsSpan(36, 4)));
    }

    /// <summary>Function ID of the Delete RPB request (JTOpen DBSQLRPBDS.FUNCTIONID_DELETE_RPB).</summary>
    public const ushort DeleteRpbRequestId = 0x1D02;

    /// <summary>
    /// Formats a Delete RPB (0x1D02) request: the 40-byte header and template, no parameters.
    /// </summary>
    public static void WriteDeleteRpb(Memory<byte> buffer, int rpbId)
    {
        WriteHostServerEnvelope(buffer, DatabaseServerId, 40, templateLength: 20, DeleteRpbRequestId, correlation: 1);
        var span = buffer.Span;
        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(20, 4), 0x80000000); // ORS: RETURN_DATA
        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(24, 4), 0);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(28, 2), 1);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(30, 2), 1);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(32, 2), 0);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(34, 2), (ushort)rpbId);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(36, 2), 0);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(38, 2), 0);
    }

    /// <summary>
    /// Deletes a Request Parameter Block and the prepared statement it holds, as JTOpen
    /// does when a statement is closed. Without this every statement left an RPB behind in
    /// the server job for the life of the (pooled) connection.
    /// A failure is logged, not thrown: the statement's own outcome matters more.
    /// </summary>
    public async Task DeleteRpbAsync(int rpbId, CancellationToken cancellationToken = default)
    {
        byte[] packet = new byte[40];
        WriteDeleteRpb(packet, rpbId);
        await SendPacketAsync(packet, cancellationToken).ConfigureAwait(false);

        var reply = await ReceiveReplyAsync(0x2800, cancellationToken).ConfigureAwait(false);
        _liveRpbs.Remove(rpbId);
        var (errorClass, rc) = ReadReturnCode(reply);
        if (errorClass != 0 && rc < 0)
            Db2Logger.Warn($"[{nameof(HostServerConnectionManager)}] Delete RPB {rpbId} failed: class={errorClass}, rc={rc}");
    }


    /// <summary>
    /// Formats a manual cursor-close packet.
    /// Necessary because leaving cursors open will quickly leak resources on the IBM i side.
    /// </summary>
    public async Task CloseCursorAsync(string cursorName, int rpbId, CancellationToken cancellationToken = default)
    {
        // Cursor bindings are EBCDIC space-padded to exactly 10 characters length.
        var cursorNameBytes = CcsidConverter.GetBytes(37, cursorName.PadRight(10, ' ').Substring(0, 10));
        int cursorNameLL = 10 + cursorNameBytes.Length;

        int length = 40 + cursorNameLL;
        byte[] p = new byte[length];

        // Frame envelope headers
        WriteHostServerEnvelope(p, (uint)length, 0x180A); // Action: Close Cursor

        BinaryPrimitives.WriteUInt32BigEndian(p.AsSpan(20, 4), 0x80000000);
        BinaryPrimitives.WriteUInt32BigEndian(p.AsSpan(24, 4), 0);
        BinaryPrimitives.WriteUInt16BigEndian(p.AsSpan(28, 2), 1);
        BinaryPrimitives.WriteUInt16BigEndian(p.AsSpan(30, 2), 1);
        BinaryPrimitives.WriteUInt16BigEndian(p.AsSpan(32, 2), 0);
        BinaryPrimitives.WriteUInt16BigEndian(p.AsSpan(34, 2), (ushort)rpbId); // The RPB that owns this cursor
        BinaryPrimitives.WriteUInt16BigEndian(p.AsSpan(36, 2), 0);
        BinaryPrimitives.WriteUInt16BigEndian(p.AsSpan(38, 2), 1);

        int offset = 40;
        // Inject cursor ID block (0x380B)
        BinaryPrimitives.WriteUInt32BigEndian(p.AsSpan(offset, 4), (uint)cursorNameLL);
        BinaryPrimitives.WriteUInt16BigEndian(p.AsSpan(offset + 4, 2), 0x380B);
        BinaryPrimitives.WriteUInt16BigEndian(p.AsSpan(offset + 6, 2), 37);
        BinaryPrimitives.WriteUInt16BigEndian(p.AsSpan(offset + 8, 2), (ushort)cursorNameBytes.Length);
        cursorNameBytes.CopyTo(p.AsSpan(offset + 10, cursorNameBytes.Length));

        await SendPacketAsync(p.AsMemory(0, length), cancellationToken).ConfigureAwait(false);
        var reply = await ReceiveReplyAsync(0x2800, cancellationToken).ConfigureAwait(false); // Block for closing acknowledgement
        if (_liveRpbs.ContainsKey(rpbId))
            _liveRpbs[rpbId] = null;

        var (errorClass, rc) = ReadReturnCode(reply);
        if (errorClass != 0 && rc < 0)
            Db2Logger.Warn($"[{nameof(HostServerConnectionManager)}] Close cursor {cursorName} failed: class={errorClass}, rc={rc}");
    }

    /// <summary>
    /// The SQL text for the log: in full only with <see cref="Db2Logger.IncludeSensitiveData"/>,
    /// since it carries the parameter values substituted into it.
    /// </summary>
    private static string DescribeSql(string sql)
        => Db2Logger.IncludeSensitiveData ? sql : $"<{sql.Length} characters; enable Db2Logger.IncludeSensitiveData to log SQL text>";
}
