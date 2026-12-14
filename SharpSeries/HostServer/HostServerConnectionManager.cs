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
/// DRDA-style SQL requests (statements, cursors, transactions) on top.
/// </summary>
/// <remarks>
/// Outside a transaction every statement is committed as soon as it succeeds (auto-commit).
/// <see cref="BeginTransactionAsync"/> switches the server job to the requested commitment
/// control level and stops the automatic commits until
/// <see cref="CommitTransactionAsync"/> or <see cref="RollbackTransactionAsync"/>, which
/// switch it back to no commitment control (*NONE).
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
    private string? _lastCursorName;
    private int _lastRpbId;

    protected override ushort ServerId => DatabaseServerId;
    protected override string ServiceName => "as-database";
    protected override int FallbackPort => 8471;

    /// <summary>
    /// Gets the name of the most recently opened server-side cursor.
    /// Prefer <see cref="QueryResult.CursorName"/>, which belongs to a specific result.
    /// </summary>
    public string? LastCursorName => _lastCursorName;

    /// <summary>
    /// True while an explicit transaction is active on this session. Statements then run
    /// under commitment control and are not committed until the transaction ends.
    /// </summary>
    public bool InTransaction { get; private set; }

    /// <summary>
    /// Executes the full IBM i Host Server connection and authentication sequence.
    /// Involves consulting the Port Mapper, establishing a socket, exchanging seeds,
    /// hashing passwords, and verifying credentials.
    /// The <paramref name="port"/> parameter is retained for API compatibility; the
    /// Server Mapper decides the actual port.
    /// </summary>
    public Task ConnectAndAuthenticateAsync(string host, int port, string user, string password, CancellationToken cancellationToken = default)
        => ConnectAndAuthenticateAsync(host, user, password, cancellationToken);

    /// <summary>
    /// Issues a hard COMMIT against the active connection.
    /// </summary>
    public async Task CommitAsync(CancellationToken cancellationToken = default)
    {
        byte[] p = new byte[40];
        WriteHostServerEnvelope(p, 40, 0x1807); // 0x1807 Action: Commit
        BinaryPrimitives.WriteUInt32BigEndian(p.AsSpan(20, 4), 0x80000000);
        await SendPacketAsync(p, cancellationToken);

        await ReceiveReplyAsync(0x2800, cancellationToken); // Await confirmation
    }

    /// <summary>
    /// Issues a hard ROLLBACK against the active connection.
    /// </summary>
    public async Task RollbackAsync(CancellationToken cancellationToken = default)
    {
        byte[] p = new byte[40];
        WriteHostServerEnvelope(p, 40, 0x1808); // 0x1808 Action: Rollback
        BinaryPrimitives.WriteUInt32BigEndian(p.AsSpan(20, 4), 0x80000000);
        await SendPacketAsync(p, cancellationToken);

        await ReceiveReplyAsync(0x2800, cancellationToken);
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
    /// Starts an explicit transaction: sets the job's commitment control level and stops
    /// committing after each statement. Tables changed inside the transaction must be
    /// journaled, as for any IBM i commitment control.
    /// </summary>
    public async Task BeginTransactionAsync(IsolationLevel isolationLevel, CancellationToken cancellationToken = default)
    {
        if (InTransaction)
            throw new InvalidOperationException("A transaction is already active on this connection.");

        string level = MapIsolationLevel(isolationLevel);
        // Runs in auto-commit mode, so the previous unit of work is closed first and
        // SET TRANSACTION is the first statement of the new one, as Db2 requires.
        await ExecuteStatementAsync($"SET TRANSACTION ISOLATION LEVEL {level}", autoCommit: true, cancellationToken);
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

        await CommitAsync(cancellationToken);
        await EndTransactionAsync(cancellationToken);
    }

    /// <summary>
    /// Rolls back the active transaction and returns the session to auto-commit mode.
    /// </summary>
    public async Task RollbackTransactionAsync(CancellationToken cancellationToken = default)
    {
        if (!InTransaction)
            throw new InvalidOperationException("No transaction is active on this connection.");

        await RollbackAsync(cancellationToken);
        await EndTransactionAsync(cancellationToken);
    }

    private async Task EndTransactionAsync(CancellationToken cancellationToken)
    {
        // Leave transaction mode first: even if switching the commitment control level
        // back fails, every later statement is still committed explicitly.
        InTransaction = false;
        await ExecuteStatementAsync("SET TRANSACTION ISOLATION LEVEL NONE", autoCommit: true, cancellationToken);
        Db2Logger.Debug($"[{nameof(HostServerConnectionManager)}] Transaction ended; back in auto-commit mode.");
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
        Db2Logger.Trace($"[{nameof(HostServerConnectionManager)}] Executing SQL (autoCommit={autoCommit}): {sql}");

        // Uniquely identify this statement to the database processor
        int id = ++_statementCounter;
        string stmtName = $"S{id:D6}";
        string cursorName = $"C{id:D6}";
        int rpbId = id;

        // Step 1: Create Request Parameter Block (RPB) (0x1D00)
        byte[] p0 = new byte[8192];
        QueryExecutor.WriteCreateRpb(p0, rpbId, stmtName, cursorName, out int len0);
        await SendPacketAsync(p0.AsMemory(0, len0), cancellationToken);
        await ReceiveReplyAsync(0x2800, cancellationToken);

        // Step 2: Prepare and Execute (0x180D)
        // Compiles and immediately executes the provided SQL.
        byte[] p1 = new byte[QueryExecutor.StatementBufferSize(sql)];
        QueryExecutor.WritePrepareAndExecute(p1, rpbId, sql, stmtName, out int len1);
        await SendPacketAsync(p1.AsMemory(0, len1), cancellationToken);

        // Listen for the combined result envelope
        var reply = await ReceiveReplyWithBodyAsync(0x2800, cancellationToken)
            ?? throw new InvalidOperationException("Host Server dropped the connection during SQL execute.");

        var (rcClass, rc) = ReadReturnCode(reply);
        Db2Logger.Debug($"[{nameof(HostServerConnectionManager)}] Execute reply: class={rcClass}, rc={rc}");

        if (rcClass != 0 && rc < 0)
        {
            // In auto-commit mode, release whatever the failed statement locked.
            // Inside a transaction the caller decides whether to roll back.
            if (autoCommit)
                await RollbackAsync(cancellationToken);
            throw new InvalidOperationException($"SQL Execute failed. Return code class: {rcClass}, return code: {rc}");
        }

        if (autoCommit)
            await CommitAsync(cancellationToken);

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
        Db2Logger.Trace($"[{nameof(HostServerConnectionManager)}] OpenQueryAsync called for SQL: {sql}");

        var result = new QueryResult();
        int id = ++_statementCounter;
        string stmtName = $"S{id:D6}";
        string cursorName = $"C{id:D6}";
        int rpbId = id;

        // Step 1: Create Request Parameter Block (RPB) (0x1D00)
        byte[] p0 = new byte[8192];
        QueryExecutor.WriteCreateRpb(p0, rpbId, stmtName, cursorName, out int len0);
        await SendPacketAsync(p0.AsMemory(0, len0), cancellationToken);
        await ReceiveReplyAsync(0x2800, cancellationToken);

        // Step 2: Prepare & Describe (0x1803)
        byte[] p1 = new byte[QueryExecutor.StatementBufferSize(sql)];
        QueryExecutor.WritePrepareRequest(p1, rpbId, sql, stmtName, out int len1);
        await SendPacketAsync(p1.AsMemory(0, len1), cancellationToken);
        var reply1 = await ReceiveReplyWithBodyAsync(0x2800, cancellationToken)
            ?? throw new InvalidOperationException("Host Server dropped the connection during SQL prepare.");

        var (prepClass, prepRc) = ReadReturnCode(reply1);
        Db2Logger.Debug($"[{nameof(HostServerConnectionManager)}] Prepare reply: class={prepClass}, rc={prepRc}");

        if (prepClass != 0 && prepRc < 0)
            throw new InvalidOperationException($"SQL Prepare failed. Return code class: {prepClass}, return code: {prepRc}");

        QueryExecutor.ParseFormatAndResults(reply1, result);

        // Step 3: Open Describe Fetch (0x180E)
        byte[] p2 = new byte[1024];
        QueryExecutor.WriteOpenDescribeFetch(p2, rpbId, cursorName, out int len2);
        await SendPacketAsync(p2.AsMemory(0, len2), cancellationToken);
        var reply2 = await ReceiveReplyWithBodyAsync(0x2800, cancellationToken)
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

        _lastCursorName = cursorName;
        _lastRpbId = rpbId;

        return result;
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
        await SendPacketAsync(packet.AsMemory(0, length), cancellationToken);

        var reply = await ReceiveReplyWithBodyAsync(0x2800, cancellationToken)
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
            result.CursorClosedByServer = true;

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

    /// <summary>
    /// Closes a cursor opened by the most recent query. Prefer the overload that takes the
    /// RPB ID, which closes the right cursor when several are open.
    /// </summary>
    public Task CloseCursorAsync(string cursorName, CancellationToken cancellationToken = default)
        => CloseCursorAsync(cursorName, _lastRpbId, cancellationToken);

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

        await SendPacketAsync(p.AsMemory(0, length), cancellationToken);
        await ReceiveReplyAsync(0x2800, cancellationToken); // Block for closing acknowledgement
    }
}
