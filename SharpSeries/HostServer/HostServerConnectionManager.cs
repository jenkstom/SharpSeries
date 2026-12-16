// This file is a derivative work of JTOpen (DatabaseConnection.java, JDServerRowCache.java,
// JDTransactionManager.java) and JTOpenLite (HostServerConnection.java, SignonConnection.java).
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 2011-2012 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.
// This file has been modified from the original.

using System.Buffers.Binary;
using System.Data;
using SharpSeries.Data;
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
internal class HostServerConnectionManager : HostServerSessionBase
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
    /// <summary>Receives the SQL warnings (positive SQLCODEs other than +100) replies carry; set by the owning connection.</summary>
    internal Action<Db2Warning>? WarningReceived { get; set; }

    private void ReportWarning(DbReply reply)
    {
        if (WarningReceived is not { } sink || reply.IsError) return;
        if (reply.SqlCa is not { SqlCode: > 0 and not 100 } sqlca) return;
        var warning = new Db2Warning(sqlca.SqlCode, sqlca.SqlState, reply.MessageId, reply.FirstLevelText ?? $"SQL warning {sqlca.SqlCode}");
        try { sink(warning); }
        catch (Exception ex) { Db2Logger.Warn($"[{nameof(HostServerConnectionManager)}] An InfoMessage handler threw: {ex.Message}"); }
    }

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
    /// ISO date and time formats, super extended data formats, the LOB threshold and
    /// naming. The reply names the server's release and job; a second request then sets
    /// the client support information that release accepts (see
    /// <see cref="ClientSupportFor"/>). With extended dynamic support on, it also creates
    /// (or finds) the SQL package.
    /// </summary>
    public override async Task ConnectAndAuthenticateAsync(string host, string user, string password, CancellationToken cancellationToken = default)
    {
        await base.ConnectAndAuthenticateAsync(host, user, password, cancellationToken).ConfigureAwait(false);

        var reply = await ExchangeAsync(WriteConnectAttributes(Options), "Setting the connection attributes", cancellationToken).ConfigureAwait(false);
        reply.ThrowIfError("Setting the connection attributes");
        ServerAttributes = ParseServerAttributes(reply.Bytes);

        // The server answers an unknown database name by staying on the system database.
        if (Options.DatabaseName is { Length: > 0 } wanted && ServerAttributes is { } attributes
            && !string.Equals(attributes.RelationalDatabaseName, wanted.Trim(), StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException(
                $"The server has no relational database named '{wanted}' (it connected to '{attributes.RelationalDatabaseName}'). Check Database in the connection string; WRKRDBDIRE lists the names.");
        }

        if (Options.Libraries is { } libraries)
        {
            if (!await AddLibrariesAsync(libraries, cancellationToken).ConfigureAwait(false) && libraries.Names.Count > 1)
            {
                // The server stops at the first library it cannot add (verified on V7R5),
                // so add them one at a time, skipping those that fail. A list that starts
                // with a missing library still replaces the user list from the first one added.
                bool clear = libraries.Indicators[0] == 'C';
                for (int i = 0; i < libraries.Names.Count; i++)
                {
                    if (await AddLibrariesAsync(libraries.Single(i, clear ? 'C' : libraries.Indicators[i]), cancellationToken).ConfigureAwait(false))
                        clear = false;
                    else
                        Db2Logger.Warn($"[{nameof(HostServerConnectionManager)}] Library {libraries.Names[i]} was not added to the library list: it does not exist, is not authorized or is already in the list.");
                }
            }
        }

        ClientSupport = ClientSupportFor(ServerAttributes?.FunctionalLevel);
        if (ClientSupport is uint support)
        {
            var supportReply = await ExchangeAsync(WriteClientSupport(support), "Setting the client support information", cancellationToken).ConfigureAwait(false);
            supportReply.ThrowIfError("Setting the client support information");
        }

        if (Options.Package is { } package)
            await CreatePackageAsync(package, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The native database (NDB) server ID, which the Add Library List request is sent to.</summary>
    public const ushort NativeDatabaseServerId = 0xE005;

    /// <summary>
    /// Formats the Add Library List request (0x180C) JTOpen's JDLibraryList sends to the
    /// native database server (0xE005), with the list of libraries parameter (0x3813).
    /// </summary>
    public static byte[] WriteAddLibraryList(LibraryList libraries)
        => new DbRequest(0x180C, DbRequest.Ors.ReturnData | DbRequest.Ors.MessageId | DbRequest.Ors.FirstLevelText, serverId: NativeDatabaseServerId)
            .Add(0x3813, libraries.ToParameter())
            .ToArray();

    /// <summary>
    /// Sends an Add Library List request. False if the server reported that a library was
    /// not added (error class 5, return code 1301: it does not exist or is already in the
    /// list), which JTOpen treats as a warning; throws for any other error.
    /// </summary>
    private async Task<bool> AddLibrariesAsync(LibraryList libraries, CancellationToken cancellationToken)
    {
        var reply = await ExchangeAsync(WriteAddLibraryList(libraries), "Setting the library list", cancellationToken).ConfigureAwait(false);
        if (reply.ErrorClass == 0) return true;
        if (reply.ErrorClass == 5 && reply.ReturnCode == 1301) return false;
        throw reply.ToException("Setting the library list");
    }

    /// <inheritdoc/>
    protected override bool AcceptsReplyFrom(ushort serverId) => serverId == NativeDatabaseServerId;

    /// <summary>The client support information sent at connect, or null if none was.</summary>
    public uint? ClientSupport { get; private set; }

    /// <summary>
    /// The client support information (0x3825) JTOpen sends for a release: 0xF6000000
    /// after V7R4 (ROWID, true auto-commit, 128-byte column and schema names, BOOLEAN,
    /// multiple SQLCAs), 0xF2000000 for V7R1-V7R4 (all but BOOLEAN), 0xE0000000 for
    /// V5R4-V6R1, 0xC0000000 for V5R3 and 0x80000000 before. Null if the release is unknown.
    /// </summary>
    public static uint? ClientSupportFor(string? functionalLevel)
    {
        if (functionalLevel is not { Length: >= 6 } level || level[0] != 'V' || level[2] != 'R' || level[4] != 'M'
            || !char.IsDigit(level[1]) || !char.IsDigit(level[3]) || !char.IsDigit(level[5]))
            return null;
        int vrm = (level[1] - '0') * 100 + (level[3] - '0') * 10 + (level[5] - '0');
        return vrm switch
        {
            > 740 => 0xF6000000,
            >= 710 => 0xF2000000,
            >= 540 => 0xE0000000,
            >= 530 => 0xC0000000,
            _ => 0x80000000,
        };
    }

    /// <summary>Formats a Set SQL Attributes request carrying only the client support information.</summary>
    public static byte[] WriteClientSupport(uint value)
        => new DbRequest(SetAttributesRequestId, DbRequest.Ors.ReturnData | DbRequest.Ors.MessageId | DbRequest.Ors.FirstLevelText)
            .AddInt32(0x3825, unchecked((int)value))
            .ToArray();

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
        var reply = await ExchangeAsync(packet.AsMemory(0, length), "Cancel", cancellationToken).ConfigureAwait(false);
        reply.ThrowIfError("Cancel");
    }

    /// <summary>
    /// Ends the server job <paramref name="jobIdentifier"/> at once (ENDJOB *IMMED), from
    /// this separate session. Used when a statement ignores a cancel request, as a CL
    /// command run through QCMDEXC does: without it the job runs on until the command
    /// ends. The server job runs under the signed-on user profile, which may end its
    /// own jobs. Returns false, never throws, if the server refused.
    /// </summary>
    public async Task<bool> EndJobAsync(string jobIdentifier, CancellationToken cancellationToken = default)
    {
        string job = jobIdentifier.PadRight(26);
        string qualified = $"{job.Substring(20, 6).Trim()}/{job.Substring(10, 10).Trim()}/{job.Substring(0, 10).Trim()}";
        try
        {
            await ExecuteSqlAsync($"CALL QSYS2.QCMDEXC('ENDJOB JOB({qualified}) OPTION(*IMMED)')", cancellationToken).ConfigureAwait(false);
            Db2Logger.Info($"[{nameof(HostServerConnectionManager)}] Ended server job {qualified}, which did not stop when cancelled.");
            return true;
        }
        catch (Db2Exception ex)
        {
            Db2Logger.Warn($"[{nameof(HostServerConnectionManager)}] Could not end server job {qualified}: {ex.Message}");
            return false;
        }
    }

    /// <summary>Use super extended data formats (0x3821 = 0xF2), as JTOpen does from V5R4.</summary>
    public const byte SuperExtendedFormats = 0xF2;

    /// <summary>
    /// Client support information JTOpen sends to servers after V7R4: the client handles
    /// 128-byte column names and the BOOLEAN type. Older releases get less; see
    /// <see cref="ClientSupportFor"/>.
    /// </summary>
    public const uint ClientSupportInformation = 0xF6000000;

    /// <summary>The largest LOB threshold the server accepts (15 MB), as JTOpen and ODBC use.</summary>
    public const int MaxLobThreshold = 15728640;

    /// <summary>
    /// Formats the Set SQL Attributes (0x1F80) request sent at connect, asking for the
    /// server attributes (which name the release and the server job, needed to cancel) and setting:
    /// <list type="bullet">
    /// <item>ISO date (0x3807) and time (0x3809) formats. Otherwise DATE and TIME values
    /// arrive in the job's format, which may be a two-digit-year *MDY.</item>
    /// <item>Super extended data formats (0x3821). With the original formats the server
    /// describes DECFLOAT columns with a slot larger than the one it fills, so rows after
    /// a DECFLOAT column are misread (verified on V7R5).</item>
    /// <item>The LOB field threshold (0x3822): LOB values up to this many bytes come
    /// inline with the row; larger ones come as locators read on demand.</item>
    /// <item>Naming convention (0x380C): 0 = SQL, 1 = system.</item>
    /// <item>When set, the default schema (0x380F) and the relational database name
    /// (0x3826, 18 characters), as JTOpen sends its "libraries" and "database name".</item>
    /// </list>
    /// Client support information (0x3825) follows in a second request, once the release
    /// is known (<see cref="WriteClientSupport"/>).
    /// </summary>
    public static byte[] WriteConnectAttributes(ConnectOptions options)
    {
        string? rdb = options.DatabaseName is { Length: > 0 } d ? d.ToUpperInvariant().PadRight(18) : null;
        if (rdb != null && rdb.Length != 18)
            throw new ArgumentException($"Database (RDB) names are at most 18 characters: '{options.DatabaseName}'.");

        var request = new DbRequest(SetAttributesRequestId,
                DbRequest.Ors.ReturnData | DbRequest.Ors.MessageId | DbRequest.Ors.FirstLevelText | DbRequest.Ors.ServerAttributes)
            .AddInt16(0x3807, DateFormatIso)
            .AddInt16(0x3809, TimeFormatIso)
            .AddByte(0x3821, SuperExtendedFormats)
            .AddInt32(0x3822, Math.Clamp(options.LobThreshold, 0, MaxLobThreshold))
            .AddInt16(0x380C, (short)(options.SystemNaming ? 1 : 0));
        if (options.ReadOnly)
            request.AddInt16(0x380E, CommitModeCs);
        if (options.DefaultSchema is { Length: > 0 } schema)
            request.AddText(0x380F, schema);
        if (rdb != null)
        {
            // Fixed-length string: CCSID, then the name padded to 18.
            byte[] data = new byte[2 + 18];
            BinaryPrimitives.WriteUInt16BigEndian(data, 37);
            CcsidConverter.GetBytes(37, rdb).CopyTo(data, 2);
            request.Add(0x3826, data);
        }
        return request.ToArray();
    }

    /// <summary>Commitment control level *CS for 0x380E (JTOpen: 0 *NONE, 1 *CHG, 2 *CS, 3 *ALL, 4 *RR).</summary>
    public const short CommitModeCs = 2;

    /// <summary>
    /// True when the session runs under commitment control outside explicit transactions:
    /// read-only sessions do, so that whatever a query's functions change can be rolled
    /// back (and changes to tables that are not journaled fail).
    /// </summary>
    public bool UnderCommitmentControl => Options.ReadOnly;

    /// <summary>
    /// Starts a unit of work under commitment control (*CS) for one read-only query on a
    /// session that does not otherwise run under it. The reader rolls it back on close.
    /// </summary>
    internal Task StartReadOnlyUnitOfWorkAsync(CancellationToken cancellationToken)
        => ExecuteAsync("SET TRANSACTION ISOLATION LEVEL CS", null, autoCommit: false, prepared: null, keepResults: false, cancellationToken);

    /// <summary>Function ID of the Create Package request (JTOpen DBSQLRequestDS.FUNCTIONID_CREATE_PACKAGE).</summary>
    public const ushort CreatePackageRequestId = 0x180F;

    /// <summary>
    /// Creates the SQL package for extended dynamic support (0x180F, as JTOpen's
    /// JDPackageManager), so prepared statements are kept on the server between
    /// connections. A package that already exists (SQL0601) is used as it is.
    /// </summary>
    private async Task CreatePackageAsync(SqlPackage package, CancellationToken cancellationToken)
    {
        var request = new DbRequest(CreatePackageRequestId, DbRequest.Ors.ReturnData | DbRequest.Ors.MessageId | DbRequest.Ors.FirstLevelText)
            .AddText(0x3804, package.Name)
            .AddName(0x3801, package.Library);
        var reply = await ExchangeAsync(request.ToArray(), "Creating the SQL package", cancellationToken).ConfigureAwait(false);
        if (reply.ErrorClass == 1 && reply.ReturnCode == -601)
        {
            Db2Logger.Debug($"[{nameof(HostServerConnectionManager)}] SQL package {package.Library}/{package.Name} already exists.");
        }
        else if (reply.IsError)
        {
            // The package cannot be used (wrong default schema, no authority, ...): carry on without it.
            Db2Logger.Warn($"[{nameof(HostServerConnectionManager)}] Extended dynamic support is off for this connection: {reply.ToException("Creating the SQL package").Message}");
            return;
        }
        Package = package;
    }

    /// <summary>The SQL package statements are prepared into, or null without extended dynamic support.</summary>
    internal SqlPackage? Package { get; private set; }

    /// <summary>
    /// Sends a request and reads its reply. A connection that closes instead of replying
    /// throws <see cref="IOException"/>.
    /// </summary>
    private async Task<DbReply> ExchangeAsync(ReadOnlyMemory<byte> packet, string operation, CancellationToken cancellationToken)
    {
        if (Options.DataCompression && packet.Length >= 24 && System.Buffers.Binary.BinaryPrimitives.ReadUInt32BigEndian(packet.Span.Slice(20, 4)) != 0)
        {
            // Ask for the reply RLE compressed (ORS bit 14), as JTOpen does with "data compression".
            var copy = packet.ToArray();
            copy[21] |= 0x04;
            packet = copy;
        }
        await SendPacketAsync(MemoryMarshalAsMemory(packet), cancellationToken).ConfigureAwait(false);
        var bytes = await ReceiveReplyWithBodyAsync(0x2800, cancellationToken).ConfigureAwait(false)
            ?? throw new IOException($"Host Server dropped the connection during {operation}.");
        return new DbReply(RleCompression.ExpandReply(bytes));
    }

    private static Memory<byte> MemoryMarshalAsMemory(ReadOnlyMemory<byte> memory)
        => System.Runtime.InteropServices.MemoryMarshal.AsMemory(memory);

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
    /// Creates the Request Parameter Block for a statement and records it as live. Like
    /// JTOpen (AS400JDBCStatement.syncRPB) it asks for no reply, so it costs no round trip:
    /// an RPB that could not be created fails the request that uses it.
    /// </summary>
    private async Task CreateRpbAsync(int rpbId, string stmtName, string cursorName, CancellationToken cancellationToken)
    {
        await SendWithoutReplyAsync(QueryExecutor.CreateRpbRequest(rpbId, stmtName, cursorName, package: null).ToArray(), cancellationToken).ConfigureAwait(false);
        _liveRpbs[rpbId] = null;
    }

    /// <summary>Allocates a statement number and creates its RPB.</summary>
    private async Task<ServerStatement> CreateStatementAsync(string sql, CancellationToken cancellationToken)
    {
        var statement = new ServerStatement(this, NextStatementId(), sql, StatementTypeOf(sql));
        await CreateRpbAsync(statement.RpbId, statement.StatementName, statement.CursorName, cancellationToken).ConfigureAwait(false);
        return statement;
    }

    /// <summary>Whether a kept statement can run now.</summary>
    internal enum StatementState
    {
        /// <summary>Its RPB is gone, or belongs to another session or lease.</summary>
        Gone,
        /// <summary>Its RPB holds an open cursor (a reader is still reading it).</summary>
        Busy,
        /// <summary>It can run.</summary>
        Ready,
    }

    internal StatementState StateOf(ServerStatement statement)
    {
        if (statement.Session != this || statement.LeaseGeneration != LeaseGeneration || IsBroken
            || !_liveRpbs.TryGetValue(statement.RpbId, out var cursor))
            return StatementState.Gone;
        return cursor == null ? StatementState.Ready : StatementState.Busy;
    }

    /// <summary>
    /// Prepares <paramref name="sql"/> into an RPB of its own and keeps it there, with the
    /// columns and parameter markers the server described, until
    /// <see cref="DeleteRpbAsync"/> releases it (or the connection closes).
    /// </summary>
    internal async Task<ServerStatement> PrepareStatementAsync(string sql, int parameterCount, CancellationToken cancellationToken)
    {
        Db2Logger.Trace($"[{nameof(HostServerConnectionManager)}] Preparing SQL ({parameterCount} parameter(s)): {DescribeSql(sql)}");
        var statement = await CreateStatementAsync(sql, cancellationToken).ConfigureAwait(false);
        try
        {
            var described = await PrepareAsync(statement.RpbId, sql, statement.StatementName, statement.StatementType,
                describeParameters: parameterCount > 0, cancellationToken).ConfigureAwait(false);
            statement.Columns.AddRange(described.Columns);
            statement.RowSize = described.RowSize;
            statement.ParameterFormats = described.ParameterFormats;
            return statement;
        }
        catch (Exception ex) when (ex is Db2Exception && !IsBroken)
        {
            await DeleteRpbAsync(statement.RpbId, cancellationToken).ConfigureAwait(false);
            throw;
        }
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
                await CloseCursorAsync(cursorName, rpbId, CursorReuse.No, cancellationToken).ConfigureAwait(false);
            await DeleteRpbAsync(rpbId, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>Number of statements (RPBs) currently allocated on the server.</summary>
    public int OpenStatementCount => _liveRpbs.Count;

    /// <summary>
    /// True once a statement may have changed the session's state for whoever uses it
    /// next: SET SCHEMA, SET PATH and other special registers, the library list or job
    /// attributes through QCMDEXC, QTEMP objects, global temporary tables, global
    /// variables. Such a session is not pooled. See <see cref="SessionState.Changes"/>.
    /// </summary>
    public bool SessionStateChanged { get; private set; }

    private void NoteSessionEffects(string sql)
    {
        if (!SessionStateChanged && SessionState.Changes(sql))
        {
            SessionStateChanged = true;
            Db2Logger.Debug($"[{nameof(HostServerConnectionManager)}] A statement changed the session state; the session will not be pooled.");
        }
    }

    /// <summary>
    /// Issues a hard COMMIT against the active connection.
    /// </summary>
    public async Task CommitAsync(CancellationToken cancellationToken = default)
    {
        var reply = await ExchangeAsync(new DbRequest(0x1807, DbRequest.Ors.Diagnostics).ToArray(), "COMMIT", cancellationToken).ConfigureAwait(false);
        reply.ThrowIfError("COMMIT");
    }

    /// <summary>
    /// Issues a hard ROLLBACK against the active connection.
    /// </summary>
    public async Task RollbackAsync(CancellationToken cancellationToken = default)
    {
        var reply = await ExchangeAsync(new DbRequest(0x1808, DbRequest.Ors.Diagnostics).ToArray(), "ROLLBACK", cancellationToken).ConfigureAwait(false);
        reply.ThrowIfError("ROLLBACK");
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
        await ExecuteAsync($"SET TRANSACTION ISOLATION LEVEL {level}", null, autoCommit: false, prepared: null, keepResults: false, cancellationToken).ConfigureAwait(false);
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
    /// Executes a non-query SQL command (INSERT/UPDATE/DELETE). Outside a transaction it
    /// takes effect at once: the session runs without commitment control (*NONE), as
    /// JTOpen's auto-commit does, so no COMMIT follows it (one would also close the
    /// cursor of every reader still open). Inside a transaction the caller commits or
    /// rolls back.
    /// </summary>
    public async Task<int> ExecuteSqlAsync(string sql, CancellationToken cancellationToken = default)
        => (await ExecuteAsync(sql, null, AutoCommit, prepared: null, keepResults: false, cancellationToken).ConfigureAwait(false)).Outcome.RowsAffected;

    /// <summary>
    /// Executes a statement that returns no result set, binding <paramref name="parameters"/>
    /// (one per parameter marker, in order) on the server. Output and input/output
    /// parameter values come back in <see cref="StatementOutcome.Outputs"/>.
    /// With <paramref name="prepared"/> (whose <see cref="StateOf"/> must be Ready) it runs
    /// that statement again with a single Execute request.
    /// </summary>
    internal async Task<StatementOutcome> ExecuteAsync(string sql, IReadOnlyList<System.Data.Common.DbParameter>? parameters, ServerStatement? prepared, CancellationToken cancellationToken)
        => (await ExecuteAsync(sql, parameters, AutoCommit, prepared, keepResults: false, cancellationToken).ConfigureAwait(false)).Outcome;

    /// <summary>
    /// Runs a CALL and opens the first result set the procedure returned, if any (null when
    /// there is none). Its RPB then stays until the reader closes (or, for a prepared
    /// command, until the command releases it), and <see cref="NextResultSetAsync"/> moves
    /// to the procedure's other result sets.
    /// </summary>
    internal async Task<(StatementOutcome Outcome, QueryResult? FirstResultSet)> CallAsync(string sql, IReadOnlyList<System.Data.Common.DbParameter>? parameters, ServerStatement? prepared, CancellationToken cancellationToken)
    {
        var (outcome, statement) = await ExecuteAsync(sql, parameters, AutoCommit, prepared, keepResults: true, cancellationToken).ConfigureAwait(false);
        if (outcome.ResultSets <= 0)
            return (outcome, null);

        var result = new QueryResult { RpbId = statement.RpbId, CursorName = statement.CursorName, StatementKept = prepared != null };
        try
        {
            await OpenResultSetAsync(result, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is Db2Exception && !IsBroken && prepared == null)
        {
            await DeleteRpbAsync(statement.RpbId, cancellationToken).ConfigureAwait(false);
            throw;
        }
        return (outcome, result);
    }

    /// <summary>
    /// Whether a statement run outside a transaction is committed (or, on failure, rolled
    /// back) by the provider: only on a session under commitment control outside
    /// transactions (<see cref="UnderCommitmentControl"/>). Otherwise the session runs at
    /// *NONE and each statement takes effect as it runs.
    /// </summary>
    private bool AutoCommit => !InTransaction && UnderCommitmentControl;

    private async Task<(StatementOutcome Outcome, ServerStatement Statement)> ExecuteAsync(string sql, IReadOnlyList<System.Data.Common.DbParameter>? parameters,
        bool autoCommit, ServerStatement? prepared, bool keepResults, CancellationToken cancellationToken)
    {
        Db2Logger.Trace($"[{nameof(HostServerConnectionManager)}] Executing {(prepared != null ? "prepared " : "")}SQL (autoCommit={autoCommit}, {parameters?.Count ?? 0} parameter(s)): {DescribeSql(sql)}");
        NoteSessionEffects(sql);

        // A statement of its own, created here and deleted when done, unless the command
        // prepared one to run again.
        bool temporary = prepared == null;
        var statement = prepared ?? await CreateStatementAsync(sql, cancellationToken).ConfigureAwait(false);
        int id = statement.RpbId;
        bool isCall = statement.StatementType == QueryExecutor.StatementTypeCall;

        DbReply reply;
        ParameterSet? bound = null;
        try
        {
            if (temporary && parameters is not { Count: > 0 })
            {
                // Prepare and Execute (0x180D): compile and run in one request.
                reply = await ExchangeAsync(QueryExecutor.PrepareAndExecuteRequest(id, sql, statement.StatementName,
                    isCall ? QueryExecutor.StatementTypeCall : null).ToArray(), "SQL execute", cancellationToken).ConfigureAwait(false);
            }
            else
            {
                // Prepare and describe the markers (unless prepared already), send their
                // format, then execute with the data.
                var formats = temporary
                    ? (await PrepareAsync(id, sql, statement.StatementName, statement.StatementType, describeParameters: true, cancellationToken).ConfigureAwait(false)).ParameterFormats
                    : statement.ParameterFormats;
                if (parameters is { Count: > 0 })
                {
                    bound = ParameterEncoder.Encode(parameters, formats);
                    await SendWithoutReplyAsync(QueryExecutor.ChangeDescriptorRequest(id, id, bound).ToArray(), cancellationToken).ConfigureAwait(false);
                }
                reply = await ExchangeAsync(QueryExecutor.ExecuteRequest(id, statement.StatementName, bound).ToArray(), "SQL execute", cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is Db2Exception or ArgumentException or NotSupportedException && !IsBroken)
        {
            if (temporary) await DeleteRpbAsync(id, cancellationToken).ConfigureAwait(false);
            if (autoCommit && ex is Db2Exception) await RollbackAsync(cancellationToken).ConfigureAwait(false);
            throw;
        }

        Db2Logger.Debug($"[{nameof(HostServerConnectionManager)}] Execute reply: class={reply.ErrorClass}, rc={reply.ReturnCode}");

        var sqlca = reply.SqlCa;
        int resultSets = isCall && !reply.IsError ? Math.Max(sqlca?.ResultSetCount ?? 0, 0) : 0;
        bool keep = keepResults && resultSets > 0;

        // Output values. A LOB output declared larger than the LOB threshold comes back as
        // a locator, which is read now, while the statement is open and before any commit.
        QueryResult? outputs = null;
        if (!reply.IsError && bound != null && bound.Formats.Count > 0 && reply.Has(0x380E))
        {
            outputs = new QueryResult();
            outputs.Columns.AddRange(bound.Formats);
            QueryExecutor.ParseFormatAndResults(reply.Bytes, outputs);
            try
            {
                await ReadOutputLocatorsAsync(outputs, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is Db2Exception && !IsBroken)
            {
                if (temporary) await DeleteRpbAsync(id, cancellationToken).ConfigureAwait(false);
                else if (resultSets > 0) await CloseCursorAsync(statement.CursorName, id, CursorReuse.Yes, cancellationToken).ConfigureAwait(false);
                if (autoCommit) await RollbackAsync(cancellationToken).ConfigureAwait(false);
                throw;
            }
        }

        // The statement is finished with: free its RPB (and prepared statement) on the
        // server, unless a reader is to read the procedure's result sets through it.
        if (temporary && !keep)
            await DeleteRpbAsync(id, cancellationToken).ConfigureAwait(false);
        else if (!temporary && !keep && resultSets > 0)
            // A prepared CALL run for its outputs only: close the result sets, keep the statement.
            await CloseCursorAsync(statement.CursorName, id, CursorReuse.Yes, cancellationToken).ConfigureAwait(false);

        if (reply.IsError)
        {
            // Under commitment control outside a transaction, release whatever the failed
            // statement locked. Inside a transaction the caller decides whether to roll back.
            if (autoCommit)
                await RollbackAsync(cancellationToken).ConfigureAwait(false);
            throw reply.ToException("SQL execute");
        }

        ReportWarning(reply);

        // A commit would close the procedure's result sets before the reader reads them.
        if (autoCommit && !keep)
            await CommitAsync(cancellationToken).ConfigureAwait(false);

        var outcome = new StatementOutcome(sqlca?.RowCount ?? QueryExecutor.ParseUpdateCount(reply.Bytes), outputs, sqlca?.ReturnStatus ?? 0, resultSets);
        return (outcome, statement);
    }

    /// <summary>
    /// Replaces each LOB locator among a call's output values with the value behind it, in
    /// the LOB's inline form (4-byte length, then the data), so the values can be decoded
    /// after the statement is gone.
    /// </summary>
    private async Task ReadOutputLocatorsAsync(QueryResult outputs, CancellationToken cancellationToken)
    {
        if (outputs.Rows.Count == 0 || !outputs.Columns.Any(c => IsLocator(c.Type))) return;
        Db2Logger.Debug($"[{nameof(HostServerConnectionManager)}] Reading {outputs.Columns.Count(c => IsLocator(c.Type))} LOB output value(s) through locators.");
        byte[] row = outputs.Rows[0];
        int[]? indicators = outputs.NullIndicators.Count > 0 ? outputs.NullIndicators[0] : null;
        using var rebuilt = new MemoryStream();
        int offset = 0;
        for (int i = 0; i < outputs.Columns.Count; i++)
        {
            var col = outputs.Columns[i];
            bool present = offset + col.Length <= row.Length;
            bool isNull = indicators != null && i < indicators.Length && indicators[i] < 0;
            if (!IsLocator(col.Type) || !present || isNull)
            {
                if (present) rebuilt.Write(row, offset, col.Length);
                offset += col.Length;
                continue;
            }

            int locator = BinaryPrimitives.ReadInt32BigEndian(row.AsSpan(offset, 4));
            bool graphic = (col.Type & ~1) == 968;
            // Column indexes in the Retrieve LOB Data request count from 1: the parameter's position.
            byte[] data = await RetrieveLobAsync(locator, i + 1, graphic, cancellationToken).ConfigureAwait(false);
            byte[] length = new byte[4];
            BinaryPrimitives.WriteInt32BigEndian(length, graphic ? data.Length / 2 : data.Length);
            rebuilt.Write(length, 0, 4);
            rebuilt.Write(data, 0, data.Length);
            outputs.Columns[i] = new ColumnDef
            {
                Name = col.Name,
                Type = (col.Type & ~1) switch { 960 => 404, 964 => 408, 968 => 412, _ => 988 } | (col.Type & 1),
                Length = 4 + data.Length,
                Ccsid = col.Ccsid,
                Scale = col.Scale,
                Precision = col.Precision,
                LobMaxSize = col.LobMaxSize,
                ParameterType = col.ParameterType,
            };
            offset += col.Length;
        }
        outputs.Rows[0] = rebuilt.ToArray();
        outputs.RowSize = outputs.Rows[0].Length;

        static bool IsLocator(int type) => (type & ~1) is 960 or 964 or 968 or 2452;
    }

    /// <summary>Most rows sent in one blocked execute, as JTOpen's maximum blocked input rows.</summary>
    internal const int MaxBlockedRows = 32000;

    /// <summary>Most bytes of row data sent in one blocked execute; more rows go in another.</summary>
    internal const int MaxBlockedBytes = 8 * 1024 * 1024;

    /// <summary>
    /// Runs one statement over many rows of input values with blocked executes: the
    /// statement is prepared once, and each Execute carries up to
    /// <see cref="MaxBlockedRows"/> rows. Returns the total rows affected, or null, having
    /// sent nothing that changes data, when the rows cannot share one format (the caller
    /// then runs them one at a time). Outside a transaction under commitment control the
    /// whole batch is committed at the end, or rolled back when a block fails.
    /// </summary>
    internal async Task<int?> ExecuteBlockedAsync(string sql, IReadOnlyList<IReadOnlyList<System.Data.Common.DbParameter>> rows, CancellationToken cancellationToken)
    {
        Db2Logger.Trace($"[{nameof(HostServerConnectionManager)}] Executing {rows.Count} row(s) blocked: {DescribeSql(sql)}");
        bool autoCommit = AutoCommit;
        NoteSessionEffects(sql);
        var statement = await CreateStatementAsync(sql, cancellationToken).ConfigureAwait(false);
        int id = statement.RpbId;
        int total = 0;
        try
        {
            var formats = (await PrepareAsync(id, sql, statement.StatementName, statement.StatementType, describeParameters: true, cancellationToken).ConfigureAwait(false)).ParameterFormats;
            int start = 0;
            while (start < rows.Count)
            {
                // A block of rows: as many as fit the row and byte limits.
                int count = Math.Min(MaxBlockedRows, rows.Count - start);
                ParameterSet? bound;
                while (true)
                {
                    bound = ParameterEncoder.EncodeRows(Slice(rows, start, count), formats);
                    if (bound == null || bound.Data.Length <= MaxBlockedBytes || count == 1) break;
                    count = Math.Max(1, count / 2);
                }
                if (bound == null)
                {
                    if (start > 0)
                        throw new InvalidOperationException("The batch's later rows cannot be sent in the format of its first ones.");
                    await DeleteRpbAsync(id, cancellationToken).ConfigureAwait(false);
                    return null;
                }

                await SendWithoutReplyAsync(QueryExecutor.ChangeDescriptorRequest(id, id, bound).ToArray(), cancellationToken).ConfigureAwait(false);
                var reply = await ExchangeAsync(QueryExecutor.ExecuteRequest(id, statement.StatementName, bound).ToArray(), "SQL execute", cancellationToken).ConfigureAwait(false);
                if (reply.IsError)
                {
                    var sqlcaError = reply.SqlCa;
                    var ex = reply.ToException("SQL execute");
                    Db2Logger.Debug($"[{nameof(HostServerConnectionManager)}] Blocked execute failed after {total + Math.Max(sqlcaError?.RowCount ?? 0, 0)} row(s).");
                    throw ex;
                }
                total += Math.Max(reply.SqlCa?.RowCount ?? QueryExecutor.ParseUpdateCount(reply.Bytes), 0);
                start += count;
            }
        }
        catch (Exception ex) when (ex is Db2Exception or ArgumentException or InvalidOperationException && !IsBroken)
        {
            await DeleteRpbAsync(id, cancellationToken).ConfigureAwait(false);
            if (autoCommit) await RollbackAsync(cancellationToken).ConfigureAwait(false);
            throw;
        }

        await DeleteRpbAsync(id, cancellationToken).ConfigureAwait(false);
        if (autoCommit) await CommitAsync(cancellationToken).ConfigureAwait(false);
        return total;
    }

    private static IReadOnlyList<T> Slice<T>(IReadOnlyList<T> list, int start, int count)
        => start == 0 && count == list.Count ? list : list.Skip(start).Take(count).ToList();

    /// <summary>The statement type (0x3812) JTOpen sends for a statement: CALL, SELECT or other.</summary>
    internal static short StatementTypeOf(string sql)
    {
        string start = sql.TrimStart(' ', '\t', '\r', '\n', '(');
        if (start.StartsWith("CALL", StringComparison.OrdinalIgnoreCase) && (start.Length == 4 || !char.IsLetterOrDigit(start[4])))
            return QueryExecutor.StatementTypeCall;
        foreach (var keyword in new[] { "SELECT", "WITH", "VALUES" })
            if (start.StartsWith(keyword, StringComparison.OrdinalIgnoreCase) && (start.Length == keyword.Length || !char.IsLetterOrDigit(start[keyword.Length])))
                return QueryExecutor.StatementTypeSelect;
        return QueryExecutor.StatementTypeOther;
    }

    private const short StatementTypeSelectValue = QueryExecutor.StatementTypeSelect;

    /// <summary>
    /// Prepares and describes a statement (0x1803), placing it in the SQL package when
    /// extended dynamic support is on and the statement qualifies. Returns its column and
    /// (when asked) parameter marker descriptions.
    /// </summary>
    private async Task<QueryResult> PrepareAsync(int rpbId, string sql, string stmtName, short statementType, bool describeParameters, CancellationToken cancellationToken)
    {
        var request = QueryExecutor.PrepareRequest(rpbId, sql, stmtName, statementType, describeParameters);
        if (Package is { } package && SessionState.BelongsInPackage(sql, describeParameters, Options.PackageCriteriaSelect))
            request.AddText(0x3804, package.Name).AddName(0x3801, package.Library);

        var reply = await ExchangeAsync(request.ToArray(), "SQL prepare", cancellationToken).ConfigureAwait(false);
        Db2Logger.Debug($"[{nameof(HostServerConnectionManager)}] Prepare reply: class={reply.ErrorClass}, rc={reply.ReturnCode}");
        reply.ThrowIfError("SQL prepare");
        ReportWarning(reply);

        var result = new QueryResult();
        QueryExecutor.ParseFormatAndResults(reply.Bytes, result);
        return result;
    }

    /// <summary>
    /// Sends a request that asks for no reply (ORS bitmap 0), such as Change Descriptor.
    /// </summary>
    private Task SendWithoutReplyAsync(byte[] packet, CancellationToken cancellationToken)
        => SendPacketAsync(packet, cancellationToken, expectReply: false);

    /// <summary>
    /// Executes a SQL Select query, parses columns definitions, and fetches the first block of data rows.
    /// Further blocks are read with <see cref="FetchNextBlockAsync"/> until
    /// <see cref="QueryResult.IsLastBlock"/> is set.
    /// </summary>
    public Task<QueryResult> OpenQueryAsync(string sql, CancellationToken cancellationToken = default)
        => OpenQueryAsync(sql, null, prepared: null, cancellationToken);

    /// <summary>
    /// Opens a query with <paramref name="parameters"/> bound to its markers on the server,
    /// and fetches the first block of rows. With <paramref name="prepared"/> (whose
    /// <see cref="StateOf"/> must be Ready) it opens that statement's cursor again with a
    /// single request, and closing the reader keeps the statement.
    /// </summary>
    internal async Task<QueryResult> OpenQueryAsync(string sql, IReadOnlyList<System.Data.Common.DbParameter>? parameters, ServerStatement? prepared, CancellationToken cancellationToken)
    {
        Db2Logger.Trace($"[{nameof(HostServerConnectionManager)}] Opening {(prepared != null ? "prepared " : "")}query: {DescribeSql(sql)}");
        NoteSessionEffects(sql);

        var statement = prepared ?? await CreateStatementAsync(sql, cancellationToken).ConfigureAwait(false);
        int id = statement.RpbId;
        string cursorName = statement.CursorName;

        try
        {
            bool bind = parameters is { Count: > 0 };
            QueryResult result;
            if (prepared == null)
            {
                result = await PrepareAsync(id, sql, statement.StatementName, StatementTypeSelectValue, bind, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                result = new QueryResult { RowSize = prepared.RowSize, ParameterFormats = prepared.ParameterFormats, StatementKept = true };
                result.Columns.AddRange(prepared.Columns);
            }

            ParameterSet? bound = null;
            if (bind)
            {
                bound = ParameterEncoder.Encode(parameters!, result.ParameterFormats);
                await SendWithoutReplyAsync(QueryExecutor.ChangeDescriptorRequest(id, id, bound).ToArray(), cancellationToken).ConfigureAwait(false);
            }

            var reply = await ExchangeAsync(QueryExecutor.OpenDescribeFetchRequest(id, cursorName, bound).ToArray(), "cursor open", cancellationToken).ConfigureAwait(false);
            Db2Logger.Debug($"[{nameof(HostServerConnectionManager)}] Open reply: class={reply.ErrorClass}, rc={reply.ReturnCode}");

            var end = ClassifyBlockEnd(reply.ErrorClass, reply.ReturnCode);
            if (end == BlockEnd.Error)
                throw reply.ToException("SQL open");
            ReportWarning(reply);

            QueryExecutor.ParseFormatAndResults(reply.Bytes, result);
            result.CursorName = cursorName;
            result.RpbId = id;
            result.IsLastBlock = end != BlockEnd.More;
            result.CursorClosedByServer = end == BlockEnd.LastAndCursorClosed;

            if (!result.CursorClosedByServer)
                _liveRpbs[id] = cursorName;
            return result;
        }
        catch (Exception ex) when (ex is Db2Exception or ArgumentException or NotSupportedException && !IsBroken)
        {
            // The server rejected the query: release the RPB before reporting it (a prepared
            // command keeps its statement).
            if (prepared == null)
                await DeleteRpbAsync(id, cancellationToken).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Opens the next result set a procedure returned in <paramref name="result"/>'s RPB
    /// and reads its columns and first block of rows into it.
    /// </summary>
    private async Task OpenResultSetAsync(QueryResult result, CancellationToken cancellationToken)
    {
        var reply = await ExchangeAsync(QueryExecutor.OpenResultSetRequest(result.RpbId).ToArray(), "result set open", cancellationToken).ConfigureAwait(false);
        Db2Logger.Debug($"[{nameof(HostServerConnectionManager)}] Result set open reply: class={reply.ErrorClass}, rc={reply.ReturnCode}");

        var end = ClassifyBlockEnd(reply.ErrorClass, reply.ReturnCode);
        if (end == BlockEnd.Error)
            throw reply.ToException("Opening a procedure result set");

        result.Columns.Clear();
        result.Rows.Clear();
        result.NullIndicators.Clear();
        result.RowSize = 0;
        QueryExecutor.ParseFormatAndResults(reply.Bytes, result);
        result.IsLastBlock = end != BlockEnd.More;
        result.CursorClosedByServer = end == BlockEnd.LastAndCursorClosed;
        _liveRpbs[result.RpbId] = result.CursorClosedByServer ? null : result.CursorName;
    }

    /// <summary>
    /// Moves a procedure's reader to its next result set: closes the current one's cursor
    /// keeping the rest (reuse indicator 0xF2, as JTOpen's getMoreResults does) and opens
    /// the next into <paramref name="result"/>.
    /// </summary>
    internal async Task NextResultSetAsync(QueryResult result, CancellationToken cancellationToken)
    {
        if (!result.CursorClosedByServer && result.CursorName != null)
            await CloseCursorAsync(result.CursorName, result.RpbId, CursorReuse.ResultSet, cancellationToken).ConfigureAwait(false);
        await OpenResultSetAsync(result, cancellationToken).ConfigureAwait(false);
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
        var reply = await ExchangeAsync(packet.AsMemory(0, length), "fetch", cancellationToken).ConfigureAwait(false);
        Db2Logger.Debug($"[{nameof(HostServerConnectionManager)}] Fetch reply: class={reply.ErrorClass}, rc={reply.ReturnCode}");

        var end = ClassifyBlockEnd(reply.ErrorClass, reply.ReturnCode);
        if (end == BlockEnd.Error)
            throw reply.ToException("SQL fetch");

        QueryExecutor.ParseFormatAndResults(reply.Bytes, result);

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
    /// JDServerRowCache.fetch() sends them. The reply carries result data, and the
    /// message and SQLCA if the fetch fails.
    /// </summary>
    public static void WriteFetch(Memory<byte> buffer, int rpbId, int blockingFactor, out int length)
    {
        byte[] packet = new DbRequest(FetchRequestId, DbRequest.Ors.Diagnostics | DbRequest.Ors.ResultData, rpbId)
            .AddInt16(0x380E, FetchNext)
            .AddInt32(0x380C, blockingFactor)
            .ToArray();
        packet.CopyTo(buffer);
        length = packet.Length;
    }

    /// <summary>
    /// Rows to request per fetch: enough to fill about 256 KB, between 1 and 256 rows.
    /// </summary>
    public static int BlockingFactorFor(int rowSize)
        => Math.Clamp(TargetBlockBytes / Math.Max(rowSize, 1), 1, MaxBlockingFactor);

    /// <summary>How a cursor reply relates to the end of the result set.</summary>
    internal enum BlockEnd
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

    /// <summary>Function ID of the Retrieve LOB Data request (JTOpen DBSQLRequestDS.FUNCTIONID_RETRIEVE_LOB_DATA).</summary>
    public const ushort RetrieveLobDataRequestId = 0x1816;

    /// <summary>Bytes (or DBCLOB characters) asked for per Retrieve LOB Data request.</summary>
    internal const int LobChunk = 4 * 1024 * 1024;

    /// <summary>
    /// Reads the whole value behind a LOB locator (a LOB larger than the LOB threshold),
    /// as JTOpen JDLobLocator does: Retrieve LOB Data (0x1816) with the locator handle
    /// (0x3818), requested size (0x3819), start offset (0x381A), no compression (0x381B)
    /// and the current length returned (0x3821), in chunks. Sizes and offsets count
    /// characters for a DBCLOB and bytes otherwise. Returns the raw bytes.
    /// </summary>
    public async Task<byte[]> RetrieveLobAsync(int locator, int columnIndex, bool graphic, CancellationToken cancellationToken = default)
    {
        using var data = new MemoryStream();
        long total = -1;
        int offset = 0;
        while (total < 0 || offset < total)
        {
            int size = total < 0 ? LobChunk : (int)Math.Min(LobChunk, total - offset);
            var request = new DbRequest(RetrieveLobDataRequestId, DbRequest.Ors.ReturnData | DbRequest.Ors.ResultData | DbRequest.Ors.MessageId | DbRequest.Ors.FirstLevelText | DbRequest.Ors.SqlCa)
                .AddInt32(0x3818, locator)
                .AddInt32(0x3819, size)
                .AddInt32(0x381A, offset)
                .AddByte(0x381B, 0xF0)
                .AddByte(0x3821, 0xF1)
                .AddInt32(0x3828, columnIndex);
            var reply = await ExchangeAsync(request.ToArray(), "LOB retrieval", cancellationToken).ConfigureAwait(false);
            reply.ThrowIfError("Reading a LOB value");

            var current = reply.Parameter(0x3810);
            if (current.Length >= 2)
            {
                int lengthSize = BinaryPrimitives.ReadUInt16BigEndian(current);
                total = lengthSize switch
                {
                    4 when current.Length >= 6 => BinaryPrimitives.ReadInt32BigEndian(current.Slice(2, 4)),
                    8 when current.Length >= 10 => BinaryPrimitives.ReadInt64BigEndian(current.Slice(2, 8)),
                    _ => 0,
                };
            }

            // LOB data (0x380F): CCSID (2), length (4), then the data.
            var chunk = reply.Parameter(0x380F);
            int bytes = chunk.Length >= 6 ? chunk.Length - 6 : 0;
            if (bytes > 0) data.Write(chunk.Slice(6, bytes));
            int units = graphic ? bytes / 2 : bytes;
            if (total < 0) total = units; // the server reported no length: take what came
            if (units == 0) break;        // nothing more to read
            offset += units;
        }
        return data.ToArray();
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
        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(20, 4), 0);          // ORS: none, so no reply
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
    /// the server job for the life of the (pooled) connection. It asks for no reply, so it
    /// costs no round trip.
    /// </summary>
    public async Task DeleteRpbAsync(int rpbId, CancellationToken cancellationToken = default)
    {
        byte[] packet = new byte[40];
        WriteDeleteRpb(packet, rpbId);
        await SendWithoutReplyAsync(packet, cancellationToken).ConfigureAwait(false);
        _liveRpbs.Remove(rpbId);
    }

    /// <summary>What becomes of a statement once its cursor closes (reuse indicator, 0x3810).</summary>
    internal enum CursorReuse : byte
    {
        /// <summary>The statement is finished with: its RPB is about to be deleted.</summary>
        No = 0xF0,
        /// <summary>The statement stays prepared to run again.</summary>
        Yes = 0xF1,
        /// <summary>The procedure's next result set is about to be opened.</summary>
        ResultSet = 0xF2,
    }

    /// <summary>
    /// Closes the cursor <paramref name="cursorName"/> held by RPB <paramref name="rpbId"/>.
    /// Necessary because leaving cursors open will quickly leak resources on the IBM i side.
    /// Like JTOpen (JDCursor.close) it asks for no reply.
    /// </summary>
    public async Task CloseCursorAsync(string cursorName, int rpbId, CursorReuse reuse = CursorReuse.No, CancellationToken cancellationToken = default)
    {
        var request = new DbRequest(0x180A, DbRequest.Ors.None, rpbId)
            .AddName(0x380B, cursorName)
            .AddByte(0x3810, (byte)reuse);
        await SendWithoutReplyAsync(request.ToArray(), cancellationToken).ConfigureAwait(false);
        if (_liveRpbs.ContainsKey(rpbId))
            _liveRpbs[rpbId] = null;
    }

    /// <summary>
    /// The SQL text for the log: in full only with <see cref="Db2Logger.IncludeSensitiveData"/>,
    /// since it carries the parameter values substituted into it.
    /// </summary>
    private static string DescribeSql(string sql)
        => Db2Logger.IncludeSensitiveData ? sql : $"<{sql.Length} characters; enable Db2Logger.IncludeSensitiveData to log SQL text>";
}
