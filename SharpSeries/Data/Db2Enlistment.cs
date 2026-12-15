using System.Transactions;
using SharpSeries.HostServer;
using SharpSeries.Logging;

namespace SharpSeries.Data;

/// <summary>
/// Runs a connection's work inside an ambient <see cref="Transaction"/> (TransactionScope)
/// as a local commitment-control transaction on the server job. Single-phase only: IBM i
/// XA is not implemented, so a second durable resource in the same scope cannot promote it
/// to a distributed transaction.
/// </summary>
internal sealed class Db2Enlistment : IPromotableSinglePhaseNotification
{
    private Db2Connection _connection;
    private readonly HostServerConnectionManager _manager;
    private string? _parkedKey;

    // Sessions whose connection closed inside a still-open scope, by transaction and
    // connection string, so the next Open in that scope reuses them (one session per scope).
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<(Transaction, string), Db2Enlistment> Parked = new();
    private readonly System.Data.IsolationLevel _isolation;
    private Action<HostServerConnectionManager, bool>? _release;

    public Db2Enlistment(Db2Connection connection, HostServerConnectionManager manager, Transaction transaction)
    {
        _connection = connection;
        _manager = manager;
        Transaction = transaction;
        _isolation = Map(transaction.IsolationLevel);
    }

    /// <summary>The ambient transaction this session is enlisted in.</summary>
    public Transaction Transaction { get; }

    /// <summary>Whether the transaction has committed or rolled back.</summary>
    public bool Completed { get; private set; }

    internal static System.Data.IsolationLevel Map(System.Transactions.IsolationLevel level) => level switch
    {
        System.Transactions.IsolationLevel.ReadUncommitted => System.Data.IsolationLevel.ReadUncommitted,
        System.Transactions.IsolationLevel.ReadCommitted => System.Data.IsolationLevel.ReadCommitted,
        System.Transactions.IsolationLevel.RepeatableRead => System.Data.IsolationLevel.RepeatableRead,
        System.Transactions.IsolationLevel.Serializable => System.Data.IsolationLevel.Serializable,
        System.Transactions.IsolationLevel.Snapshot => System.Data.IsolationLevel.Serializable,
        System.Transactions.IsolationLevel.Chaos => System.Data.IsolationLevel.ReadUncommitted,
        _ => System.Data.IsolationLevel.ReadCommitted,
    };

    /// <summary>
    /// The connection closed while the transaction is still open: hand the session to
    /// <paramref name="release"/> once the transaction ends (true: it can be pooled).
    /// </summary>
    public void ReleaseWhenDone(string connectionString, Action<HostServerConnectionManager, bool> release)
    {
        _release = release;
        _parkedKey = connectionString;
        Parked[(Transaction, connectionString)] = this;
    }

    /// <summary>The session left by a closed connection in this scope, now taken by <paramref name="connection"/>.</summary>
    public static Db2Enlistment? TakeParked(Transaction transaction, string connectionString, Db2Connection connection)
    {
        if (!Parked.TryRemove((transaction, connectionString), out var enlistment)) return null;
        lock (enlistment)
        {
            if (enlistment.Completed) return null;
            enlistment._release = null;
            enlistment._parkedKey = null;
            enlistment._connection = connection;
            return enlistment;
        }
    }

    /// <summary>The enlisted session.</summary>
    public HostServerConnectionManager Manager => _manager;

    public void Initialize()
        => _manager.BeginTransactionAsync(_isolation).GetAwaiter().GetResult();

    public void SinglePhaseCommit(SinglePhaseEnlistment singlePhaseEnlistment)
    {
        try
        {
            _manager.CommitTransactionAsync().GetAwaiter().GetResult();
            Finish(true);
            singlePhaseEnlistment.Committed();
        }
        catch (Exception ex)
        {
            Db2Logger.Warn($"[{nameof(Db2Enlistment)}] Commit failed: {ex.Message}");
            TryRollback();
            Finish(false);
            singlePhaseEnlistment.Aborted(ex);
        }
    }

    public void Rollback(SinglePhaseEnlistment singlePhaseEnlistment)
    {
        bool clean = TryRollback();
        Finish(clean);
        singlePhaseEnlistment.Aborted();
    }

    public byte[] Promote()
        => throw new TransactionPromotionException(
            "SharpSeries cannot take part in a distributed transaction: IBM i XA is not supported. Use one connection string per TransactionScope.");

    private bool TryRollback()
    {
        try
        {
            if (_manager.InTransaction)
                _manager.RollbackTransactionAsync().GetAwaiter().GetResult();
            return true;
        }
        catch (Exception ex)
        {
            Db2Logger.Warn($"[{nameof(Db2Enlistment)}] Rollback failed: {ex.Message}");
            return false;
        }
    }

    private void Finish(bool clean)
    {
        Action<HostServerConnectionManager, bool>? release;
        lock (this)
        {
            Completed = true;
            if (_parkedKey != null) Parked.TryRemove(new KeyValuePair<(Transaction, string), Db2Enlistment>((Transaction, _parkedKey), this));
            release = _release;
            _release = null;
        }
        _connection.EnlistmentEnded(this);
        release?.Invoke(_manager, clean);
    }
}
