#if NET
using System.Collections;
using System.Data;
using System.Data.Common;
using System.Text.RegularExpressions;

namespace SharpSeries.Data;

/// <summary>
/// Runs several commands in order on one connection. Consecutive commands with the same
/// <c>INSERT ... VALUES (?, ...)</c> text and only input parameters are sent together as
/// one blocked insert (JTOpen's batch execute: every row in one request, up to 32000 rows
/// per block), so loading many rows costs a few round trips instead of one per row. Other
/// commands run one after another.
/// </summary>
/// <remarks>
/// Only the last command may return rows: <see cref="DbBatch.ExecuteReader()"/> runs the
/// others and returns the reader of the last. A blocked insert reports its rows affected
/// as a whole; each of its commands gets 1 in <see cref="DbBatchCommand.RecordsAffected"/>
/// when every row was inserted. Outside a transaction a failure stops the batch: commands
/// already run stay done (and, without commitment control, so do the rows of a block that
/// were inserted before the failing one). Run the batch in a transaction to make it all or
/// nothing.
/// </remarks>
public sealed class Db2Batch : DbBatch
{
    private readonly Db2BatchCommandCollection _commands = new();
    private Db2Command? _running;

    /// <summary>Creates an empty batch.</summary>
    public Db2Batch() { }

    /// <summary>Creates an empty batch on <paramref name="connection"/>.</summary>
    public Db2Batch(Db2Connection connection, Db2Transaction? transaction = null)
    {
        Connection = connection;
        Transaction = transaction;
    }

    /// <summary>The commands, run in order.</summary>
    public new Db2BatchCommandCollection BatchCommands => _commands;

    /// <inheritdoc/>
    protected override DbBatchCommandCollection DbBatchCommands => _commands;

    /// <summary>Seconds each command may run (default 30; 0 waits indefinitely).</summary>
    public override int Timeout { get; set; } = 30;

    /// <summary>The connection the batch runs on.</summary>
    public new Db2Connection? Connection { get; set; }

    /// <inheritdoc/>
    protected override DbConnection? DbConnection
    {
        get => Connection;
        set => Connection = (Db2Connection?)value;
    }

    /// <summary>The transaction the batch runs in.</summary>
    public new Db2Transaction? Transaction { get; set; }

    /// <inheritdoc/>
    protected override DbTransaction? DbTransaction
    {
        get => Transaction;
        set => Transaction = (Db2Transaction?)value;
    }

    /// <inheritdoc/>
    protected override DbBatchCommand CreateDbBatchCommand() => new Db2BatchCommand();

    /// <summary>Cancels the command running now, if any.</summary>
    public override void Cancel() => _running?.Cancel();

    /// <summary>Statements are prepared as they run; this does nothing.</summary>
    public override void Prepare() { }

    /// <inheritdoc cref="Prepare"/>
    public override Task PrepareAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

    /// <summary>Runs every command and returns the total rows affected.</summary>
    public override int ExecuteNonQuery() => ExecuteNonQueryAsync(CancellationToken.None).GetAwaiter().GetResult();

    /// <inheritdoc cref="ExecuteNonQuery"/>
    public override async Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken = default)
    {
        int total = 0;
        await RunAsync(_commands.Count, async (command, batchCommand, ct) =>
        {
            int rows = await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            batchCommand.SetRecordsAffected(rows);
            return rows;
        }, rows => total += Math.Max(rows, 0), cancellationToken).ConfigureAwait(false);
        return total;
    }

    /// <summary>Runs every command and returns the first value of the last one's first row.</summary>
    public override object? ExecuteScalar() => ExecuteScalarAsync(CancellationToken.None).GetAwaiter().GetResult();

    /// <inheritdoc cref="ExecuteScalar"/>
    public override async Task<object?> ExecuteScalarAsync(CancellationToken cancellationToken = default)
    {
        await using var reader = await ExecuteDbDataReaderAsync(CommandBehavior.Default, cancellationToken).ConfigureAwait(false);
        return await reader.ReadAsync(cancellationToken).ConfigureAwait(false) && reader.FieldCount > 0 ? reader.GetValue(0) : null;
    }

    /// <inheritdoc/>
    protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior)
        => ExecuteDbDataReaderAsync(behavior, CancellationToken.None).GetAwaiter().GetResult();

    /// <inheritdoc/>
    protected override async Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken)
    {
        if (_commands.Count == 0)
            throw new InvalidOperationException("The batch has no commands.");
        for (int i = 0; i < _commands.Count - 1; i++)
            if (_commands[i].CommandType == CommandType.Text && Db2Command.IsReadOnlyQuery(_commands[i].CommandText))
                throw new NotSupportedException("Only the last command of a batch may return rows.");

        await RunAsync(_commands.Count - 1, async (command, batchCommand, ct) =>
        {
            int rows = await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            batchCommand.SetRecordsAffected(rows);
            return rows;
        }, _ => { }, cancellationToken).ConfigureAwait(false);

        var last = _commands[^1];
        var lastCommand = CommandFor(last);
        _running = lastCommand;
        try
        {
            return await lastCommand.ExecuteReaderAsync(behavior, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _running = null;
        }
    }

    // Runs the first `count` commands, blocking runs of the same INSERT together.
    private async Task RunAsync(int count, Func<Db2Command, Db2BatchCommand, CancellationToken, Task<int>> single, Action<int> added, CancellationToken cancellationToken)
    {
        if (Connection == null)
            throw new InvalidOperationException("The batch has no connection.");
        for (int c = 0; c < _commands.Count; c++) _commands[c].SetRecordsAffected(-1);

        int i = 0;
        while (i < count)
        {
            var first = _commands[i];
            int end = i + 1;
            Db2Command.Statement? statement = null;
            if (IsBlockable(first))
            {
                statement = Db2Command.ResolveStatement(first.CommandText, first.CommandType, first.Parameters);
                while (end < count && IsBlockable(_commands[end]) && _commands[end].CommandText == first.CommandText) end++;
            }

            if (end - i > 1 && statement != null)
            {
                var rows = new List<IReadOnlyList<DbParameter>>(end - i);
                for (int k = i; k < end; k++)
                {
                    var resolved = Db2Command.ResolveStatement(_commands[k].CommandText, _commands[k].CommandType, _commands[k].Parameters);
                    if (resolved.Bound.Any(p => p.Direction != ParameterDirection.Input)) { rows = null; break; }
                    rows.Add(resolved.Bound);
                }
                if (rows != null)
                {
                    using var command = CommandFor(first);
                    _running = command;
                    int? total;
                    try { total = await command.ExecuteBlockedAsync(statement.Sql, rows, cancellationToken).ConfigureAwait(false); }
                    finally { _running = null; }
                    if (total is { } affected)
                    {
                        for (int k = i; k < end; k++)
                            _commands[k].SetRecordsAffected(affected == end - i ? 1 : -1);
                        added(affected);
                        i = end;
                        continue;
                    }
                }
            }

            for (int k = i; k < end; k++)
            {
                using var command = CommandFor(_commands[k]);
                _running = command;
                try { added(await single(command, _commands[k], cancellationToken).ConfigureAwait(false)); }
                finally { _running = null; }
            }
            i = end;
        }
    }

    // An INSERT whose VALUES clause is only parameter markers (named or positional), as
    // JTOpen requires for a blocked insert.
    private static readonly Regex BlockableInsert = new(
        @"^\s*INSERT\s+INTO\s+[^()]+?(\([^()]*\))?\s*VALUES\s*\(\s*(\?|[@:][A-Za-z_][\w#$@]*)(\s*,\s*(\?|[@:][A-Za-z_][\w#$@]*))*\s*\)\s*;?\s*$",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    private static bool IsBlockable(Db2BatchCommand command)
        => command.CommandType == CommandType.Text && command.Parameters.Count > 0 && BlockableInsert.IsMatch(command.CommandText);

    private Db2Command CommandFor(Db2BatchCommand batchCommand)
    {
        var command = new Db2Command(batchCommand.CommandText, Connection!)
        {
            CommandType = batchCommand.CommandType,
            CommandTimeout = Timeout,
            Transaction = Transaction,
        };
        foreach (DbParameter parameter in batchCommand.Parameters)
            command.Parameters.Add(parameter);
        return command;
    }
}

/// <summary>One command of a <see cref="Db2Batch"/>.</summary>
public sealed class Db2BatchCommand : DbBatchCommand
{
    private readonly Db2ParameterCollection _parameters = new();
    private int _recordsAffected = -1;

    /// <summary>Creates an empty command.</summary>
    public Db2BatchCommand() { }

    /// <summary>Creates a command with this SQL text.</summary>
    public Db2BatchCommand(string commandText) => CommandText = commandText;

    /// <inheritdoc/>
    public override string CommandText { get; set; } = string.Empty;

    /// <inheritdoc/>
    public override CommandType CommandType { get; set; } = CommandType.Text;

    /// <summary>Rows the command changed once the batch ran, or -1.</summary>
    public override int RecordsAffected => _recordsAffected;

    internal void SetRecordsAffected(int value) => _recordsAffected = value;

    /// <summary>The command's parameters.</summary>
    public new Db2ParameterCollection Parameters => _parameters;

    /// <inheritdoc/>
    protected override DbParameterCollection DbParameterCollection => _parameters;

    /// <inheritdoc/>
    public override bool CanCreateParameter => true;

    /// <inheritdoc/>
    public override DbParameter CreateParameter() => new Db2Parameter();
}

/// <summary>The commands of a <see cref="Db2Batch"/>.</summary>
public sealed class Db2BatchCommandCollection : DbBatchCommandCollection
{
    private readonly List<Db2BatchCommand> _commands = new();

    /// <inheritdoc/>
    public override int Count => _commands.Count;

    /// <inheritdoc/>
    public override bool IsReadOnly => false;

    /// <summary>The command at <paramref name="index"/>.</summary>
    public new Db2BatchCommand this[int index]
    {
        get => _commands[index];
        set => _commands[index] = value;
    }

    /// <summary>Adds a command.</summary>
    public void Add(Db2BatchCommand item) => _commands.Add(item);

    /// <inheritdoc/>
    public override void Add(DbBatchCommand item) => _commands.Add((Db2BatchCommand)item);

    /// <inheritdoc/>
    public override void Clear() => _commands.Clear();

    /// <inheritdoc/>
    public override bool Contains(DbBatchCommand item) => item is Db2BatchCommand c && _commands.Contains(c);

    /// <inheritdoc/>
    public override void CopyTo(DbBatchCommand[] array, int arrayIndex)
    {
        for (int i = 0; i < _commands.Count; i++) array[arrayIndex + i] = _commands[i];
    }

    /// <inheritdoc/>
    public override IEnumerator<DbBatchCommand> GetEnumerator() => _commands.GetEnumerator();

    /// <inheritdoc/>
    public override int IndexOf(DbBatchCommand item) => item is Db2BatchCommand c ? _commands.IndexOf(c) : -1;

    /// <inheritdoc/>
    public override void Insert(int index, DbBatchCommand item) => _commands.Insert(index, (Db2BatchCommand)item);

    /// <inheritdoc/>
    public override bool Remove(DbBatchCommand item) => item is Db2BatchCommand c && _commands.Remove(c);

    /// <inheritdoc/>
    public override void RemoveAt(int index) => _commands.RemoveAt(index);

    /// <inheritdoc/>
    protected override DbBatchCommand GetBatchCommand(int index) => _commands[index];

    /// <inheritdoc/>
    protected override void SetBatchCommand(int index, DbBatchCommand batchCommand) => _commands[index] = (Db2BatchCommand)batchCommand;
}

#endif
