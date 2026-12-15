#pragma warning disable CS8765 // Nullability of type of parameter doesn't match overridden member
using System.Data;
using System.Data.Common;
using SharpSeries.HostServer;

namespace SharpSeries.Data;

/// <summary>
/// Represents an open connection to an IBM i Db2 database.
/// This class is the primary entry point for establishing a session with the host server.
/// It extends the standard ADO.NET <see cref="DbConnection"/> to provide integration
/// with existing .NET data access patterns.
/// </summary>
public class Db2Connection : DbConnection
#if !NET
    , IAsyncDisposable
#endif
{
#if !NET
    /// <summary>Disposes the object; on .NET Standard 2.0 the base class has no asynchronous disposal.</summary>
    public virtual ValueTask DisposeAsync()
    {
        Dispose();
        return default;
    }
#endif

    // The builder responsible for parsing and managing the connection string properties.
    private Db2ConnectionStringBuilder _connectionStringBuilder = new();
    
    // Tracks the current state of the connection (e.g., Closed, Open).
    private ConnectionState _state = ConnectionState.Closed;
    
    // Internal flag to track if the connection is currently explicitly set to read-only mode during this session.
    private bool _readOnly;

    /// <summary>
    /// The underlying manager handling the physical network connection and host server protocol
    /// communication with the IBM i Host Server. This is internal so the provider's
    /// components (like DbCommand) can use it, but it remains hidden from end-users.
    /// </summary>
    internal HostServerConnectionManager? HostServerManager
    {
        get => _manager;
        private set
        {
            if (_manager != null) _manager.WarningReceived = null;
            _manager = value;
            if (value != null) value.WarningReceived = w => InfoMessage?.Invoke(this, new Db2InfoMessageEventArgs(w));
        }
    }
    private HostServerConnectionManager? _manager;

    /// <summary>
    /// Raised for each SQL warning the server returns with a statement that succeeded
    /// (a positive SQLCODE other than +100, no rows), such as SQL0445 when a value was
    /// truncated. Runs on the thread that ran the statement; an exception it throws is logged
    /// and ignored.
    /// </summary>
    public event EventHandler<Db2InfoMessageEventArgs>? InfoMessage;

    /// <summary>
    /// The server job running this connection's SQL, as IBM i names it
    /// (<c>number/user/name</c>, e.g. <c>123456/QUSER/QZDASOINIT</c>), for WRKJOB, job logs
    /// or QSYS2.JOB_INFO; null when closed.
    /// </summary>
    public string? ServerJob => HostServerManager?.ServerJobIdentifier is { Length: 26 } id
        ? $"{id[20..].Trim()}/{id[10..20].Trim()}/{id[..10].Trim()}"
        : null;

    /// <summary>
    /// Empties the pool of <paramref name="connection"/>'s connection string: idle sessions
    /// are signed off now, sessions in use when they are closed. Use it after a server
    /// restart or password change.
    /// </summary>
    public static void ClearPool(Db2Connection connection)
    {
        ArgumentNullException.ThrowIfNull(connection);
        SharpSeries.Pool.ConnectionPool.ClearPool(connection.ConnectionString);
    }

    /// <summary>Empties every connection pool, as <see cref="ClearPool"/> does for one.</summary>
    public static void ClearAllPools() => SharpSeries.Pool.ConnectionPool.ClearAllPools();

    /// <summary>
    /// Gets or sets the string used to open a Db2 database.
    /// Uses <see cref="Db2ConnectionStringBuilder"/> under the hood to parse and store values.
    /// </summary>
    public override string ConnectionString
    {
        get => _connectionStringBuilder.ConnectionString;
        set => _connectionStringBuilder.ConnectionString = value ?? string.Empty;
    }

    /// <summary>
    /// The relational database (RDB) name: the one the server reports while open, otherwise
    /// the connection string's Database (empty for the system database).
    /// </summary>
    public override string Database => HostServerManager?.ServerAttributes?.RelationalDatabaseName ?? _connectionStringBuilder.Database;

    /// <summary>
    /// Gets the name of the database server to which to connect.
    /// </summary>
    public override string DataSource => _connectionStringBuilder.Server;

    /// <summary>
    /// The IBM i release the server reported at connect, such as "V7R5M0".
    /// </summary>
    /// <exception cref="InvalidOperationException">The connection is not open.</exception>
    public override string ServerVersion => HostServerManager is { } manager
        ? manager.ServerAttributes?.Release ?? ""
        : throw new InvalidOperationException("ServerVersion requires an open connection.");

    /// <summary>
    /// Gets the current state of the connection.
    /// </summary>
    public override ConnectionState State => _state;

    /// <summary>
    /// Indicates whether the connection is in read-only mode.
    /// A connection can be read-only if specified in the connection string 
    /// OR explicitly set via <see cref="SetReadOnly(bool)"/>.
    /// </summary>
    public bool IsReadOnly => _readOnly || _connectionStringBuilder.ReadOnly;

    /// <summary>
    /// Initializes a new instance of the <see cref="Db2Connection"/> class.
    /// </summary>
    public Db2Connection()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="Db2Connection"/> class with the specified connection string.
    /// </summary>
    /// <param name="connectionString">The connection used to open the database.</param>
    public Db2Connection(string connectionString)
    {
        ConnectionString = connectionString;
    }

    /// <summary>
    /// Toggles the connection's read-only mode dynamically for the current session.
    /// </summary>
    /// <param name="readOnly">True to enforce read-only access; false otherwise.</param>
    /// <exception cref="InvalidOperationException">
    /// Thrown if the connection is closed, or if attempting to disable read-only mode
    /// on a connection that was fundamentally configured as read-only in its connection string.
    /// </exception>
    public void SetReadOnly(bool readOnly)
    {
        if (_state != ConnectionState.Open)
            throw new InvalidOperationException("Connection is not open.");

        // If the connection string dictated 'Read Only=true', we cannot override it to false later.
        if (!readOnly && _connectionStringBuilder.ReadOnly)
            throw new InvalidOperationException("Cannot disable read-only on a connection opened with 'Read Only=true'.");

        _readOnly = readOnly;
    }

    /// <summary>
    /// Not supported: a session is tied to its relational database for its whole life.
    /// Set Database in the connection string to pick one, and Default Schema (or run
    /// SET SCHEMA) to change where unqualified names resolve.
    /// </summary>
    /// <exception cref="NotSupportedException">Always.</exception>
    public override void ChangeDatabase(string databaseName)
        => throw new NotSupportedException(
            "IBM i cannot switch the relational database of an open connection. Open a connection with Database set in the connection string instead, or use Default Schema / SET SCHEMA to change the default schema.");

    /// <summary>
    /// Closes the connection. With pooling on, the session goes back to the
    /// <see cref="SharpSeries.Pool.ConnectionPool"/> for reuse, but only clean:
    /// cursors and statements left open by unclosed readers are released, and an active
    /// transaction is rolled back so the next user never inherits uncommitted work.
    /// A session that cannot be cleaned, or whose connection failed, is disconnected
    /// instead of pooled. So is one a statement may have changed for its next user
    /// (SET SCHEMA, SET PATH, a CL command through QCMDEXC, QTEMP objects, global
    /// temporary tables): the next Open then gets a fresh server job. Readers still open on this connection stop working.
    /// </summary>
    public override void Close()
    {
        if (_state != ConnectionState.Open || HostServerManager == null)
            return;

        var manager = HostServerManager;
        HostServerManager = null;
        _activeTransaction = null;

        // Enlisted in a TransactionScope that is still open: the session must outlive this
        // connection until the transaction commits or rolls back, then goes back as usual.
        var enlistment = _enlistment;
        _enlistment = null;
        if (enlistment is { Completed: false })
        {
            manager.EndLease(); // readers of this connection stop using the session
            enlistment.ReleaseWhenDone(ConnectionString, (m, clean) => ReleaseSession(m, clean));
            _state = ConnectionState.Closed;
            OnStateChange(new StateChangeEventArgs(ConnectionState.Open, ConnectionState.Closed));
            return;
        }

        ReleaseSession(manager, true);

        // Update ADO.NET state and notify listeners
        _state = ConnectionState.Closed;
        OnStateChange(new StateChangeEventArgs(ConnectionState.Open, ConnectionState.Closed));
    }

    // Cleans a session and returns it to the pool, or disconnects it.
    private void ReleaseSession(HostServerConnectionManager manager, bool clean)
    {
        bool reusable = clean && _connectionStringBuilder.Pooling && !manager.IsBroken && !manager.SessionStateChanged;
        if (reusable)
        {
            try
            {
                if (manager.InTransaction)
                    manager.RollbackTransactionAsync().GetAwaiter().GetResult();
                if (manager.OpenStatementCount > 0)
                    manager.ReleaseStatementsAsync().GetAwaiter().GetResult();
            }
            catch (Exception ex)
            {
                SharpSeries.Logging.Db2Logger.Warn($"[{nameof(Db2Connection)}] Could not clean the session for reuse ({ex.Message}); disconnecting it.");
                reusable = false;
            }
        }

        // From here on, readers created on this connection no longer touch the session.
        manager.EndLease();

        if (!_connectionStringBuilder.Pooling)
            manager.Disconnect();
        else if (reusable)
            SharpSeries.Pool.ConnectionPool.ReturnConnection(ConnectionString, manager);
        else
            SharpSeries.Pool.ConnectionPool.DiscardConnection(ConnectionString, manager);
    }

    /// <summary>
    /// Closes the connection (returning its session to the pool), as ADO.NET requires of
    /// Dispose, so a <c>using</c> block never leaks a session.
    /// </summary>
    protected override void Dispose(bool disposing)
    {
        if (disposing)
            Close();
        base.Dispose(disposing);
    }

    /// <summary>
    /// Synchronously opens a connection to a database.
    /// This delegates entirely to the asynchronous OpenAsync method.
    /// </summary>
    public override void Open()
    {
        OpenAsync().GetAwaiter().GetResult();
    }

    /// <summary>
    /// Asynchronously opens a connection: takes a healthy session from the pool, or signs
    /// on a new one. 'Connection Timeout' bounds both the wait for a pooled session and
    /// the sign-on.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    public override async Task OpenAsync(CancellationToken cancellationToken)
    {
        // Don't try to open an already opened connection
        if (_state != ConnectionState.Closed)
            return;

        var b = _connectionStringBuilder;
        var options = b.ConnectOptions; // validates Naming before connecting
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (b.ConnectionTimeout > 0)
            timeout.CancelAfter(TimeSpan.FromSeconds(b.ConnectionTimeout));

        // Reopened inside a TransactionScope that already has this connection string's
        // session: carry on in that session, so the scope stays single-phase.
        if (b.Enlist && System.Transactions.Transaction.Current is { } scope
            && Db2Enlistment.TakeParked(scope, ConnectionString, this) is { } parked)
        {
            HostServerManager = parked.Manager;
            _enlistment = parked;
            _state = ConnectionState.Open;
            OnStateChange(new StateChangeEventArgs(ConnectionState.Closed, ConnectionState.Open));
            return;
        }

        try
        {
            HostServerManager = b.Pooling
                ? await SharpSeries.Pool.ConnectionPool.GetConnectionAsync(
                    ConnectionString, b.Server, b.Port, b.UserID, b.Password, timeout.Token, b.PoolOptions, options).ConfigureAwait(false)
                : await SharpSeries.Pool.ConnectionPool.CreateAsync(b.Server, b.Port, b.UserID, b.Password, timeout.Token, options).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"Connecting to {b.Server} did not complete within {b.ConnectionTimeout} seconds ('Connection Timeout').");
        }

        // Mark as open and notify listeners
        _state = ConnectionState.Open;
        OnStateChange(new StateChangeEventArgs(ConnectionState.Closed, ConnectionState.Open));

        if (b.Enlist && System.Transactions.Transaction.Current is { } ambient)
        {
            try { EnlistTransaction(ambient); }
            catch { Close(); throw; }
        }
    }

    // The TransactionScope this connection's session is enlisted in, if any.
    private Db2Enlistment? _enlistment;

    /// <summary>
    /// Enlists the connection in <paramref name="transaction"/> (a TransactionScope's
    /// transaction): the work done on it commits or rolls back with the scope. Open does
    /// this by itself when <see cref="Db2ConnectionStringBuilder.Enlist"/> is on (the
    /// default) and a scope is active. Only single-phase: a second connection to another
    /// resource manager in the same scope fails with a TransactionPromotionException.
    /// The tables changed must be journaled, as for <see cref="DbConnection.BeginTransaction()"/>.
    /// Pass null to do nothing.
    /// </summary>
    public override void EnlistTransaction(System.Transactions.Transaction? transaction)
    {
        if (transaction == null) return;
        if (_state != ConnectionState.Open || HostServerManager == null)
            throw new InvalidOperationException("Connection is not open.");
        if (_enlistment != null)
        {
            if (_enlistment.Transaction.Equals(transaction)) return;
            throw new InvalidOperationException("The connection is already enlisted in another transaction.");
        }
        if (_activeTransaction != null || HostServerManager.InTransaction)
            throw new InvalidOperationException("The connection has a local transaction active; commit or roll it back before enlisting.");

        var enlistment = new Db2Enlistment(this, HostServerManager, transaction);
        if (!transaction.EnlistPromotableSinglePhase(enlistment))
            throw new NotSupportedException(
                "The transaction already has a distributed or promotable participant; SharpSeries supports only single-phase (local) transactions.");
        _enlistment = enlistment;
    }

    internal void EnlistmentEnded(Db2Enlistment enlistment)
    {
        if (ReferenceEquals(_enlistment, enlistment))
            _enlistment = null;
    }

    /// <summary>
    /// Asks the server to cancel the statement this connection is running. The request
    /// goes over a short-lived second session, since this connection's own session is busy
    /// waiting for the statement's reply; that reply then reports the cancellation and
    /// the session stays usable. Returns false if the server never reported its job name.
    /// </summary>
    internal async Task<bool> CancelRunningStatementAsync(CancellationToken cancellationToken = default)
    {
        string? job = HostServerManager?.ServerJobIdentifier;
        if (job == null) return false;

        var b = _connectionStringBuilder;
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (b.ConnectionTimeout > 0)
            timeout.CancelAfter(TimeSpan.FromSeconds(b.ConnectionTimeout));

        var canceller = await SharpSeries.Pool.ConnectionPool.CreateAsync(b.Server, b.Port, b.UserID, b.Password, timeout.Token, SideSessionOptions).ConfigureAwait(false);
        try
        {
            await canceller.CancelJobStatementAsync(job, timeout.Token).ConfigureAwait(false);
            return true;
        }
        finally
        {
            canceller.Disconnect();
        }
    }

    // A short-lived session for cancel and end-job requests: same server, port and TLS.
    private SharpSeries.HostServer.ConnectOptions SideSessionOptions => new()
    {
        Tls = _connectionStringBuilder.TlsOptions,
        AdditionalAuthenticationFactor = _connectionStringBuilder.AdditionalAuthenticationFactor is { Length: > 0 } f ? f : null,
    };

    /// <summary>Whether a stuck statement's server job is ended (see <see cref="Db2ConnectionStringBuilder.CancelEndsJob"/>).</summary>
    internal bool CancelEndsJob => _connectionStringBuilder.CancelEndsJob;

    /// <summary>
    /// Ends the server job of <paramref name="manager"/> (ENDJOB *IMMED) from a short-lived
    /// second session: for a statement that ignored a cancel, such as a CL command run
    /// through QCMDEXC. The session is broken afterwards and is never pooled.
    /// </summary>
    internal async Task<bool> EndServerJobAsync(SharpSeries.HostServer.HostServerConnectionManager manager, CancellationToken cancellationToken = default)
    {
        string? job = manager.ServerJobIdentifier;
        if (job == null) return false;

        var b = _connectionStringBuilder;
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (b.ConnectionTimeout > 0)
            timeout.CancelAfter(TimeSpan.FromSeconds(b.ConnectionTimeout));

        var ender = await SharpSeries.Pool.ConnectionPool.CreateAsync(b.Server, b.Port, b.UserID, b.Password, timeout.Token, SideSessionOptions).ConfigureAwait(false);
        try
        {
            return await ender.EndJobAsync(job, timeout.Token).ConfigureAwait(false);
        }
        finally
        {
            ender.Disconnect();
        }
    }

    // The transaction currently active on this connection, if any.
    private Db2Transaction? _activeTransaction;

    /// <summary>
    /// Starts a database transaction. Until it is committed or rolled back, every
    /// command on this connection runs inside it and nothing is committed automatically.
    /// The tables it changes must be journaled, as IBM i commitment control requires.
    /// </summary>
    /// <param name="isolationLevel">
    /// Specifies the isolation level for the transaction: ReadUncommitted (*CHG),
    /// ReadCommitted or Unspecified (*CS), RepeatableRead (*ALL), or Serializable (*RR).
    /// </param>
    /// <returns>An object representing the new transaction.</returns>
    protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel)
    {
        if (_state != ConnectionState.Open || HostServerManager == null)
            throw new InvalidOperationException("Connection is not open.");
        if (_enlistment != null)
            throw new InvalidOperationException("The connection is enlisted in a TransactionScope; it cannot start a local transaction.");
        if (_activeTransaction != null || HostServerManager.InTransaction)
            throw new InvalidOperationException("A transaction is already active on this connection.");

        HostServerManager.BeginTransactionAsync(isolationLevel).GetAwaiter().GetResult();
        return _activeTransaction = new Db2Transaction(this, isolationLevel);
    }

    /// <summary>
    /// Called by <see cref="Db2Transaction"/> once it has committed or rolled back.
    /// </summary>
    internal void TransactionEnded(Db2Transaction transaction)
    {
        if (ReferenceEquals(_activeTransaction, transaction))
            _activeTransaction = null;
    }

    /// <summary>Returns the MetaDataCollections collection: the collections GetSchema knows.</summary>
    public override DataTable GetSchema() => SchemaCollections.Get(this, DbMetaDataCollectionNames.MetaDataCollections, null);

    /// <summary>Returns the named schema collection; see <see cref="GetSchema(string, string?[])"/>.</summary>
    public override DataTable GetSchema(string collectionName) => SchemaCollections.Get(this, collectionName, null);

    /// <summary>
    /// Returns a schema collection: MetaDataCollections, DataSourceInformation, DataTypes,
    /// Restrictions and ReservedWords, and from the QSYS2 catalog Schemas, Tables (TABLE_SCHEMA,
    /// TABLE_NAME, TABLE_TYPE), Columns, Views, Procedures, ProcedureParameters, Indexes,
    /// IndexColumns, PrimaryKeys and ForeignKeys. Restrictions are exact names, upper-case
    /// unless the object was created with a delimited name; null matches everything.
    /// </summary>
    public override DataTable GetSchema(string collectionName, string?[] restrictionValues)
        => SchemaCollections.Get(this, collectionName, restrictionValues);

#if NET
    /// <summary>Batches are supported (<see cref="Db2Batch"/>).</summary>
    public override bool CanCreateBatch => true;

    /// <summary>Creates a <see cref="Db2Batch"/> on this connection.</summary>
    protected override DbBatch CreateDbBatch() => new Db2Batch(this);

    /// <summary>Creates a <see cref="Db2Batch"/> on this connection.</summary>
    public new Db2Batch CreateBatch() => new Db2Batch(this);
#endif

    /// <summary>Creates a <see cref="Db2Command"/> on this connection.</summary>
    protected override DbCommand CreateDbCommand()
    {
        return new Db2Command { Connection = this };
    }
}
