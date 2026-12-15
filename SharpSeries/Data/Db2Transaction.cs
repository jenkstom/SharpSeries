using System.Data;
using System.Data.Common;

namespace SharpSeries.Data;

/// <summary>
/// Represents a database transaction to be made against an IBM i Db2 database.
/// Starting one switches the server job to commitment control at the requested isolation
/// level; every command on the connection then runs inside it, and nothing is committed
/// until <see cref="Commit"/>. Disposing an uncommitted transaction rolls it back.
/// Outside a transaction each statement is committed as soon as it succeeds.
/// </summary>
public sealed class Db2Transaction : DbTransaction
{
    private Db2Connection _connection;
    private IsolationLevel _isolationLevel;
    private bool _completed; // Prevents double-resolution of transaction

    /// <summary>
    /// Initializes a new instance of the Db2Transaction class.
    /// Use <see cref="DbConnection.BeginTransaction()"/>, which also starts the transaction
    /// on the server; constructing one directly does not.
    /// </summary>
    public Db2Transaction(DbConnection connection, IsolationLevel isolationLevel)
    {
        _connection = connection as Db2Connection ?? throw new ArgumentNullException(nameof(connection));
        _isolationLevel = isolationLevel;
    }

    /// <summary>
    /// Gets the DbConnection object associated with the transaction, or null if the transaction is no longer valid.
    /// </summary>
    protected override DbConnection? DbConnection => _completed ? null : _connection;

    /// <summary>
    /// Specifies the IsolationLevel for this transaction.
    /// </summary>
    public override IsolationLevel IsolationLevel => _isolationLevel;

    /// <summary>
    /// Commits the database transaction (0x1807) and returns the connection to auto-commit.
    /// If the commit fails the transaction stays active, so it can still be rolled back.
    /// </summary>
    /// <exception cref="InvalidOperationException">Thrown if the transaction has already been resolved or the connection is closed.</exception>
    public override void Commit()
    {
        var manager = ActiveManager();
        manager.CommitTransactionAsync().GetAwaiter().GetResult();
        Complete();
    }

    /// <summary>
    /// Rolls back a transaction from a pending state (0x1808), releasing its locks, and
    /// returns the connection to auto-commit.
    /// </summary>
    /// <exception cref="InvalidOperationException">Thrown if the transaction has already been resolved or the connection is closed.</exception>
    public override void Rollback()
    {
        var manager = ActiveManager();
        try
        {
            manager.RollbackTransactionAsync().GetAwaiter().GetResult();
        }
        finally
        {
            Complete();
        }
    }

    /// <summary>Commits the transaction without blocking a thread on the reply.</summary>
#if NET
    public override async Task CommitAsync(CancellationToken cancellationToken = default)
#else
    public async Task CommitAsync(CancellationToken cancellationToken = default)
#endif
    {
        var manager = ActiveManager();
        await manager.CommitTransactionAsync(cancellationToken).ConfigureAwait(false);
        Complete();
    }

    /// <summary>Rolls the transaction back without blocking a thread on the reply.</summary>
#if NET
    public override async Task RollbackAsync(CancellationToken cancellationToken = default)
#else
    public async Task RollbackAsync(CancellationToken cancellationToken = default)
#endif
    {
        var manager = ActiveManager();
        try { await manager.RollbackTransactionAsync(cancellationToken).ConfigureAwait(false); }
        finally { Complete(); }
    }

    /// <summary>Savepoints are supported.</summary>
#if NET
    public override bool SupportsSavepoints => true;
#else
    public bool SupportsSavepoints => true;
#endif

    /// <summary>
    /// Sets a savepoint (<c>SAVEPOINT name ON ROLLBACK RETAIN CURSORS</c>): a later
    /// <see cref="Rollback(string)"/> undoes only the work done after it. Setting a
    /// savepoint again with the same name moves it.
    /// </summary>
#if NET
    public override void Save(string savepointName)
#else
    public void Save(string savepointName)
#endif
        => RunSavepoint($"SAVEPOINT {SavepointName(savepointName)} ON ROLLBACK RETAIN CURSORS");

    /// <summary>Undoes the work done since the savepoint (<c>ROLLBACK TO SAVEPOINT</c>); the transaction stays active.</summary>
#if NET
    public override void Rollback(string savepointName)
#else
    public void Rollback(string savepointName)
#endif
        => RunSavepoint($"ROLLBACK TO SAVEPOINT {SavepointName(savepointName)}");

    /// <summary>Releases the savepoint (<c>RELEASE SAVEPOINT</c>), keeping the work done since it.</summary>
#if NET
    public override void Release(string savepointName)
#else
    public void Release(string savepointName)
#endif
        => RunSavepoint($"RELEASE SAVEPOINT {SavepointName(savepointName)}");

    private void RunSavepoint(string sql)
    {
        ActiveManager();
        using var command = _connection.CreateCommand();
        command.Transaction = this;
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    // An ordinary identifier is used as is (the server upper-cases it); anything else is delimited.
    internal static string SavepointName(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        if (name.Length <= 128 && System.Text.RegularExpressions.Regex.IsMatch(name, "^[A-Za-z_#@$][A-Za-z0-9_#@$]*$"))
            return name;
        return "\"" + name.Replace("\"", "\"\"") + "\"";
    }

    /// <summary>
    /// Rolls back the transaction if it was neither committed nor rolled back.
    /// </summary>
    protected override void Dispose(bool disposing)
    {
        if (disposing && !_completed)
        {
            try
            {
                if (_connection.HostServerManager?.InTransaction == true)
                    Rollback();
            }
            catch
            {
                // Dispose must not throw; closing the connection retries the rollback.
            }
        }
        base.Dispose(disposing);
    }

    private SharpSeries.HostServer.HostServerConnectionManager ActiveManager()
    {
        if (_completed)
            throw new InvalidOperationException("Transaction has already been committed or rolled back.");

        var manager = _connection.HostServerManager;
        if (manager == null || !manager.InTransaction)
            throw new InvalidOperationException("The transaction is no longer active: its connection was closed.");
        return manager;
    }

    private void Complete()
    {
        _completed = true;
        _connection.TransactionEnded(this);
    }
}
