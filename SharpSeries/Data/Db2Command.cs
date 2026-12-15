#pragma warning disable CS8765 // Nullability of type of parameter doesn't match overridden member
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Linq;
using System.Text;

namespace SharpSeries.Data;

/// <summary>
/// Represents a SQL statement or stored procedure to execute against an IBM i Db2 database.
/// Provides methods to execute commands that return single values, result sets, or just row counts.
/// </summary>
public class Db2Command : DbCommand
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

    private string _commandText = string.Empty;
    private int _commandTimeout = 30; // Default timeout of 30 seconds for command execution
    private CommandType _commandType = CommandType.Text; // Default to raw SQL text
    private DbConnection? _dbConnection;
    private DbTransaction? _dbTransaction;
    private bool _designTimeVisible = true;
    private UpdateRowSource _updateRowSource = UpdateRowSource.Both;
    
    // Internal collection holding parameters associated with the command
    private Db2ParameterCollection _parameters = new();

    /// <summary>
    /// Initializes a new, empty instance of the <see cref="Db2Command"/> class.
    /// </summary>
    public Db2Command() { }

    /// <summary>
    /// Initializes a new instance of the <see cref="Db2Command"/> class with the text of the query.
    /// </summary>
    /// <param name="cmdText">The text of the query.</param>
    public Db2Command(string cmdText)
    {
        _commandText = cmdText;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="Db2Command"/> class with the text of the query and a connection.
    /// </summary>
    /// <param name="cmdText">The text of the query.</param>
    /// <param name="connection">A <see cref="DbConnection"/> that represents the connection to an instance of IBM i Db2.</param>
    public Db2Command(string cmdText, DbConnection connection)
    {
        _commandText = cmdText;
        _dbConnection = connection;
    }

    /// <summary>
    /// Gets or sets the SQL statement or stored procedure to execute at the data source.
    /// </summary>
    public override string CommandText
    {
        get => _commandText;
        set
        {
            if (value != _commandText) Unprepare();
            _commandText = value;
        }
    }

    /// <summary>
    /// Gets or sets the wait time (in seconds) before terminating the attempt to execute a command and generating an error.
    /// </summary>
    public override int CommandTimeout
    {
        get => _commandTimeout;
        set => _commandTimeout = value;
    }

    /// <summary>
    /// Gets or sets a value indicating how the <see cref="CommandText"/> property is to be interpreted.
    /// Supports <see cref="CommandType.Text"/> or <see cref="CommandType.StoredProcedure"/>.
    /// </summary>
    public override CommandType CommandType
    {
        get => _commandType;
        set
        {
            if (value != _commandType) Unprepare();
            _commandType = value;
        }
    }

    /// <summary>
    /// Gets or sets a value indicating whether the command object should be visible in a customized Windows Forms Designer control.
    /// </summary>
    public override bool DesignTimeVisible
    {
        get => _designTimeVisible;
        set => _designTimeVisible = value;
    }

    /// <summary>
    /// Gets or sets how command results are applied to the DataRow when used by the DbDataAdapter.Update method.
    /// </summary>
    public override UpdateRowSource UpdatedRowSource
    {
        get => _updateRowSource;
        set => _updateRowSource = value;
    }

    /// <summary>
    /// Gets or sets the <see cref="DbConnection"/> used by this <see cref="DbCommand"/>.
    /// </summary>
    protected override DbConnection? DbConnection
    {
        get => _dbConnection;
        set => _dbConnection = value;
    }

    /// <summary>
    /// Gets the collection of <see cref="DbParameter"/> objects, bound in order to the
    /// statement's <c>?</c> markers on the server (never written into the SQL text).
    /// </summary>
    protected override DbParameterCollection DbParameterCollection => _parameters;

    /// <summary>
    /// Gets or sets the <see cref="DbTransaction"/> within which this <see cref="DbCommand"/> object executes.
    /// </summary>
    protected override DbTransaction? DbTransaction
    {
        get => _dbTransaction;
        set => _dbTransaction = value;
    }

    // The connection while a statement of this command runs on it; Cancel uses it.
    private volatile Db2Connection? _running;

    /// <summary>
    /// Cancels the statement this command is running, if any: the server stops it and the
    /// command fails with an exception. Sent over a second connection to the server, as
    /// JTOpen does. Like other providers, Cancel never throws; if nothing is running or
    /// the cancel cannot be delivered, nothing happens.
    /// </summary>
    public override void Cancel()
    {
        var connection = _running;
        if (connection == null) return;
        try
        {
            connection.CancelRunningStatementAsync().GetAwaiter().GetResult();
        }
        catch (Exception ex)
        {
            SharpSeries.Logging.Db2Logger.Warn($"[{nameof(Db2Command)}] Cancel could not be delivered: {ex.Message}");
        }
    }

    /// <summary>
    /// Executes a SQL statement against the connection and returns the number of rows affected.
    /// Typically used for INSERT, UPDATE, DELETE or CALL statements. Output, input/output
    /// and return-value parameters are set when it returns.
    /// </summary>
    /// <returns>The number of rows affected.</returns>
    /// <exception cref="InvalidOperationException">
    /// Thrown if the connection is missing, closed, or set to read-only mode.
    /// </exception>
    /// <exception cref="Db2Exception">The server rejected the statement.</exception>
    /// <exception cref="TimeoutException">The statement ran longer than <see cref="CommandTimeout"/>.</exception>
    public override int ExecuteNonQuery() => ExecuteNonQueryAsync(CancellationToken.None).GetAwaiter().GetResult();

    /// <summary>
    /// Asynchronously executes a statement and returns the number of rows affected.
    /// Cancelling the token cancels the statement on the server.
    /// </summary>
    public override async Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken)
    {
        var db2conn = OpenConnection();

        // Prevent modification commands if the connection is in read-only mode
        if (db2conn.IsReadOnly)
            throw new InvalidOperationException("Connection is read-only. ExecuteNonQuery is not allowed.");

        var statement = ResolveStatement();
        var outcome = await RunAsync(db2conn, async (manager, ct) =>
        {
            var prepared = await PreparedForAsync(manager, statement, ct).ConfigureAwait(false);
            if (prepared?.StatementType == SharpSeries.HostServer.QueryExecutor.StatementTypeSelect) prepared = null;
            return await manager.ExecuteAsync(statement.Sql, statement.Bound, prepared, ct).ConfigureAwait(false);
        }, cancellationToken).ConfigureAwait(false);
        statement.ApplyOutputs(outcome);
        return outcome.RowsAffected;
    }

    /// <summary>
    /// Executes the query, and returns the first column of the first row in the result set returned by the query.
    /// Additional columns or rows are ignored.
    /// </summary>
    /// <returns>The first column of the first row in the result set, or null if the result set is empty.</returns>
    public override object? ExecuteScalar() => ExecuteScalarAsync(CancellationToken.None).GetAwaiter().GetResult();

    /// <summary>
    /// Asynchronously returns the first column of the first row, or null if there is none.
    /// </summary>
    public override async Task<object?> ExecuteScalarAsync(CancellationToken cancellationToken)
    {
        await using var reader = (Db2DataReader)await ExecuteDbDataReaderAsync(CommandBehavior.Default, cancellationToken).ConfigureAwait(false);
        if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false) && reader.FieldCount > 0)
            return reader.GetValue(0);
        return null;
    }

    /// <summary>
    /// Prepares the statement on the server and keeps it there, so that each later
    /// execution sends only its parameter values: one request instead of a prepare and an
    /// execute. Checks first that there are as many parameter markers as input and output
    /// parameters. Changing <see cref="CommandText"/> or <see cref="CommandType"/>,
    /// disposing the command or closing the connection releases the statement; a command
    /// that runs on another connection, or with SQL that changed, prepares again.
    /// </summary>
    /// <exception cref="Db2Exception">The server rejected the statement.</exception>
    public override void Prepare()
    {
        var db2conn = OpenConnection();
        var statement = ResolveStatement();
        Unprepare();
        _wantsPrepared = true;
        RunAsync(db2conn, (manager, ct) => PreparedForAsync(manager, statement, ct), CancellationToken.None).GetAwaiter().GetResult();
    }

    /// <inheritdoc cref="Prepare"/>
#if NET
    public override Task PrepareAsync(CancellationToken cancellationToken = default)
#else
    public Task PrepareAsync(CancellationToken cancellationToken = default)
#endif
    {
        var db2conn = OpenConnection();
        var statement = ResolveStatement();
        Unprepare();
        _wantsPrepared = true;
        return RunAsync(db2conn, (manager, ct) => PreparedForAsync(manager, statement, ct), cancellationToken);
    }

    // After Prepare: the statement kept on the server, while it is still there.
    private SharpSeries.HostServer.ServerStatement? _prepared;
    private bool _wantsPrepared;

    /// <summary>
    /// The prepared statement to run <paramref name="statement"/> with, preparing it (again)
    /// when it is not on the server: first use, another connection, or SQL that changed.
    /// Null when the command is not prepared, or when a reader still reads the statement
    /// (it then runs as an unprepared one).
    /// </summary>
    private async Task<SharpSeries.HostServer.ServerStatement?> PreparedForAsync(SharpSeries.HostServer.HostServerConnectionManager manager, Statement statement, CancellationToken cancellationToken)
    {
        if (!_wantsPrepared) return null;
        int parameterCount = statement.Bound?.Count ?? 0;
        if (_prepared != null)
        {
            var state = manager.StateOf(_prepared);
            bool matches = _prepared.Sql == statement.Sql && (parameterCount == 0 || _prepared.ParameterFormats != null);
            if (state == SharpSeries.HostServer.HostServerConnectionManager.StatementState.Busy)
                return null;
            if (state == SharpSeries.HostServer.HostServerConnectionManager.StatementState.Ready)
            {
                if (matches) return _prepared;
                await manager.DeleteRpbAsync(_prepared.RpbId, cancellationToken).ConfigureAwait(false);
            }
            _prepared = null;
        }
        _prepared = await manager.PrepareStatementAsync(statement.Sql, parameterCount, cancellationToken).ConfigureAwait(false);
        return _prepared;
    }

    /// <summary>Releases the statement <see cref="Prepare"/> kept on the server, if any.</summary>
    private void Unprepare()
    {
        _wantsPrepared = false;
        var prepared = _prepared;
        _prepared = null;
        if (prepared == null) return;
        try
        {
            // A reader still reading it closes the cursor; the connection's close (or
            // return to the pool) then deletes the statement.
            if (prepared.Session.StateOf(prepared) == SharpSeries.HostServer.HostServerConnectionManager.StatementState.Ready)
                prepared.Session.DeleteRpbAsync(prepared.RpbId).GetAwaiter().GetResult();
        }
        catch (Exception ex)
        {
            SharpSeries.Logging.Db2Logger.Warn($"[{nameof(Db2Command)}] Releasing the prepared statement failed: {ex.Message}");
        }
    }

    /// <summary>Releases the statement <see cref="Prepare"/> kept on the server.</summary>
    protected override void Dispose(bool disposing)
    {
        if (disposing) Unprepare();
        base.Dispose(disposing);
    }

    /// <summary>
    /// Creates a new instance of a <see cref="DbParameter"/> object.
    /// </summary>
    /// <returns>A new <see cref="Db2Parameter"/>.</returns>
    protected override DbParameter CreateDbParameter()
    {
        return new Db2Parameter();
    }

    /// <summary>
    /// Executes the command text against the connection and returns a <see cref="DbDataReader"/>.
    /// On a read-only connection only queries are allowed (see <see cref="IsReadOnlyQuery"/>).
    /// </summary>
    /// <param name="behavior">One of the <see cref="CommandBehavior"/> values.</param>
    /// <returns>A <see cref="DbDataReader"/> object.</returns>
    /// <exception cref="InvalidOperationException">Thrown if the connection is not set or is closed.</exception>
    protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior)
        => ExecuteDbDataReaderAsync(behavior, CancellationToken.None).GetAwaiter().GetResult();

    /// <summary>
    /// Asynchronously opens the query and returns a reader over its rows. Cancelling the
    /// token cancels the query on the server, and <see cref="CommandTimeout"/> applies to
    /// opening it and to each later fetch of rows.
    /// </summary>
    /// <remarks>
    /// On a read-only connection the query runs inside a unit of work under commitment
    /// control that is rolled back when the reader closes. So a function the query calls
    /// cannot keep a change to a journaled table, and fails (SQL7008) changing a table
    /// that is not journaled. Programs that write without commitment control (native
    /// I/O in an external function, for example) are beyond its reach: restrict those
    /// with object authority on the server.
    /// </remarks>
    protected override async Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken)
    {
        var db2conn = OpenConnection();
        var statement = ResolveStatement();
        string sql = statement.Sql;

        if (db2conn.IsReadOnly && !IsReadOnlyQuery(sql))
            throw new InvalidOperationException("Connection is read-only. Only a single SELECT, VALUES or WITH query that does not change data is allowed.");

        var manager = db2conn.HostServerManager!;

        // A procedure call: run it, set its output parameters, and read the result sets it
        // returned (NextResult moves from one to the next). None gives an empty reader.
        if (SharpSeries.HostServer.HostServerConnectionManager.StatementTypeOf(sql) == SharpSeries.HostServer.QueryExecutor.StatementTypeCall)
        {
            var (outcome, first) = await RunAsync(db2conn, async (m, ct) =>
                await m.CallAsync(sql, statement.Bound, await PreparedForAsync(m, statement, ct).ConfigureAwait(false), ct).ConfigureAwait(false),
                cancellationToken).ConfigureAwait(false);
            statement.ApplyOutputs(outcome);
            if (first == null)
                return new Db2DataReader(new SharpSeries.HostServer.QueryResult { IsLastBlock = true });
            return new Db2DataReader(first, manager, cursorName: null,
                runner: (operation, ct) => RunAsync(db2conn, operation, ct),
                resultSetsRemaining: outcome.ResultSets - 1);
        }

        bool guard = db2conn.IsReadOnly && !manager.InTransaction;
        if (guard && !manager.UnderCommitmentControl)
            await RunAsync(db2conn, async (m, ct) => { await m.StartReadOnlyUnitOfWorkAsync(ct).ConfigureAwait(false); return 0; }, cancellationToken).ConfigureAwait(false);

        var res = await RunAsync(db2conn, async (m, ct) =>
            await m.OpenQueryAsync(sql, statement.Bound, await PreparedForAsync(m, statement, ct).ConfigureAwait(false), ct).ConfigureAwait(false),
            cancellationToken).ConfigureAwait(false);
        return new Db2DataReader(res, manager, cursorName: null,
            runner: (operation, ct) => RunAsync(db2conn, operation, ct),
            rollbackOnClose: guard);
    }

    /// <summary>
    /// Runs this command's statement once over every row of <paramref name="rows"/> (each a
    /// list of input parameters, one per marker) with blocked executes, under this
    /// command's timeout and cancellation. Null when the rows cannot be blocked.
    /// </summary>
    internal Task<int?> ExecuteBlockedAsync(string sql, IReadOnlyList<IReadOnlyList<DbParameter>> rows, CancellationToken cancellationToken)
    {
        var db2conn = OpenConnection();
        if (db2conn.IsReadOnly)
            throw new InvalidOperationException("Connection is read-only. ExecuteNonQuery is not allowed.");
        return RunAsync(db2conn, (manager, ct) => manager.ExecuteBlockedAsync(sql, rows, ct), cancellationToken);
    }

    private Db2Connection OpenConnection()
        => _dbConnection is Db2Connection db2conn && db2conn.HostServerManager != null
            ? db2conn
            : throw new InvalidOperationException("Connection not set or closed");

    // After asking the server to cancel, how long to wait for the statement's reply before
    // abandoning the session (it is then discarded rather than pooled).
    internal static TimeSpan CancelGrace = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Runs one server operation under <see cref="CommandTimeout"/> and the caller's token.
    /// Either one first cancels the statement on the server, which answers with an error
    /// and leaves the session usable. If no reply comes within a grace period the wait is
    /// abandoned, which marks the session broken, and (unless "Cancel Ends Job" is off)
    /// the server job is ended so a statement that ignores cancels, such as a CL command
    /// run through QCMDEXC, does not run on.
    /// </summary>
    private async Task<T> RunAsync<T>(Db2Connection connection, Func<SharpSeries.HostServer.HostServerConnectionManager, CancellationToken, Task<T>> operation, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var manager = connection.HostServerManager
            ?? throw new InvalidOperationException("The connection this command or reader belongs to has been closed.");

        using var abandon = new CancellationTokenSource();
        int reason = 0; // 1 = timed out, 2 = cancelled by the caller
        void Trigger(int why)
        {
            if (Interlocked.CompareExchange(ref reason, why, 0) != 0) return;
            _ = Task.Run(async () =>
            {
                try { await connection.CancelRunningStatementAsync().ConfigureAwait(false); }
                catch (Exception ex) { SharpSeries.Logging.Db2Logger.Warn($"[{nameof(Db2Command)}] Cancel could not be delivered: {ex.Message}"); }
                try { abandon.CancelAfter(CancelGrace); } catch (ObjectDisposedException) { }
            });
        }

        // The statement ignored the cancel: end its server job rather than leave it running.
        using var stuck = abandon.Token.Register(() =>
        {
            if (!connection.CancelEndsJob) return;
            _ = Task.Run(async () =>
            {
                try { await connection.EndServerJobAsync(manager).ConfigureAwait(false); }
                catch (Exception ex) { SharpSeries.Logging.Db2Logger.Warn($"[{nameof(Db2Command)}] Could not end the server job of a statement that ignored a cancel: {ex.Message}"); }
            });
        });

        using var timer = _commandTimeout > 0
            ? new Timer(_ => Trigger(1), null, TimeSpan.FromSeconds(_commandTimeout), Timeout.InfiniteTimeSpan)
            : null;
        using var registration = cancellationToken.Register(() => Trigger(2));

        _running = connection;
        try
        {
            return await operation(manager, abandon.Token).ConfigureAwait(false);
        }
        catch (Exception ex) when (Volatile.Read(ref reason) == 1)
        {
            throw new TimeoutException($"The command did not complete within its CommandTimeout of {_commandTimeout} seconds and was cancelled.", ex);
        }
        catch (Exception ex) when (Volatile.Read(ref reason) == 2)
        {
            throw new OperationCanceledException("The command was cancelled.", ex, cancellationToken);
        }
        finally
        {
            _running = null;
        }
    }

    /// <summary>
    /// A statement ready to send: its SQL text and the parameters bound to its markers,
    /// in order. A <see cref="ParameterDirection.ReturnValue"/> parameter has no marker;
    /// it receives a procedure's RETURN value.
    /// </summary>
    internal sealed record Statement(string Sql, IReadOnlyList<DbParameter> Bound, DbParameter? ReturnValue)
    {
        public void ApplyOutputs(SharpSeries.HostServer.StatementOutcome outcome)
        {
            if (ReturnValue != null)
                ReturnValue.Value = outcome.ReturnStatus;

            var outputs = outcome.Outputs;
            if (outputs == null || outputs.Rows.Count == 0) return;
            var row = outputs.Rows[0];
            var indicators = outputs.NullIndicators.Count > 0 ? outputs.NullIndicators[0] : null;
            int offset = 0;
            for (int i = 0; i < Bound.Count && i < outputs.Columns.Count; i++)
            {
                var col = outputs.Columns[i];
                var parameter = Bound[i];
                if (parameter.Direction is ParameterDirection.Output or ParameterDirection.InputOutput)
                {
                    bool isNull = indicators != null && i < indicators.Length && indicators[i] < 0;
                    parameter.Value = isNull || offset + col.Length > row.Length
                        ? DBNull.Value
                        : SharpSeries.Types.ColumnDecoder.Decode(col, row.AsSpan(offset, col.Length));
                }
                offset += col.Length;
            }
        }
    }

    /// <summary>
    /// Works out the statement to send. A <see cref="CommandType.StoredProcedure"/> becomes
    /// <c>CALL name(?, ...)</c> with one marker per non-return-value parameter. Text may
    /// name its parameters (<c>@id</c> or <c>:id</c>), which become <c>?</c> markers bound to
    /// the parameters of those names (see <see cref="RewriteNamedMarkers"/>); otherwise the
    /// number of <c>?</c> markers (outside literals, delimited identifiers and comments)
    /// must match the number of parameters. Parameter values are bound on the server.
    /// </summary>
    private Statement ResolveStatement() => ResolveStatement(_commandText, _commandType, _parameters);

    internal static Statement ResolveStatement(string commandText, CommandType commandType, DbParameterCollection parameters)
    {
        string sql = commandText;
        var bound = new List<DbParameter>(parameters.Count);
        DbParameter? returnValue = null;
        for (int i = 0; i < parameters.Count; i++)
        {
            var parameter = parameters[i];
            if (parameter.Direction == ParameterDirection.ReturnValue)
            {
                if (returnValue != null)
                    throw new InvalidOperationException("A command can have only one ReturnValue parameter.");
                returnValue = parameter;
            }
            else
            {
                bound.Add(parameter);
            }
        }

        if (commandType == CommandType.StoredProcedure)
        {
            sql = $"CALL {sql}({string.Join(", ", Enumerable.Repeat("?", bound.Count))})";
        }
        else if (bound.Count > 0)
        {
            var byName = new Dictionary<string, DbParameter>(StringComparer.OrdinalIgnoreCase);
            foreach (var parameter in bound)
            {
                string name = BareName(parameter.ParameterName);
                if (name.Length > 0) byName.TryAdd(name, parameter);
            }
            if (byName.Count > 0)
            {
                var (rewritten, names) = RewriteNamedMarkers(sql, byName.ContainsKey);
                if (names.Count > 0)
                {
                    if (CountParameterMarkers(rewritten) != names.Count)
                        throw new InvalidOperationException("The command text mixes named parameters (@name or :name) with positional ? markers; use one or the other.");
                    return new Statement(rewritten, names.Select(n => byName[n]).ToList(), returnValue);
                }
            }
        }

        int markers = CountParameterMarkers(sql);
        if (markers != bound.Count)
            throw new InvalidOperationException($"The command text has {markers} parameter marker(s) but {bound.Count} parameter(s) were supplied.");

        return new Statement(sql, bound, returnValue);
    }

    /// <summary>A parameter name without its <c>@</c>, <c>:</c> or <c>?</c> prefix.</summary>
    internal static string BareName(string? name)
        => string.IsNullOrEmpty(name) ? "" : name[0] is '@' or ':' or '?' ? name.Substring(1) : name;

    /// <summary>
    /// Replaces each named marker, <c>@name</c> or <c>:name</c>, whose name
    /// <paramref name="isParameter"/> knows, with a <c>?</c> marker, outside string
    /// literals, delimited identifiers and comments. Returns the new text and the names in
    /// marker order; a name may appear more than once. Other <c>@</c> and <c>:</c> text
    /// (a label such as <c>L1:</c>, or a name no parameter has) is left alone.
    /// </summary>
    internal static (string Sql, List<string> Names) RewriteNamedMarkers(string sql, Func<string, bool> isParameter)
    {
        var names = new List<string>();
        var text = new System.Text.StringBuilder(sql.Length);
        for (int i = 0; i < sql.Length;)
        {
            char c = sql[i];
            int skip = SkipQuotedOrComment(sql, i);
            if (skip > i)
            {
                text.Append(sql, i, skip - i);
                i = skip;
                continue;
            }
            if ((c == '@' || c == ':') && i + 1 < sql.Length && IsNameStart(sql[i + 1])
                && (i == 0 || !IsNamePart(sql[i - 1]) && sql[i - 1] != ':'))
            {
                int end = i + 1;
                while (end < sql.Length && IsNamePart(sql[end])) end++;
                string name = sql.Substring(i + 1, end - i - 1);
                if (isParameter(name))
                {
                    names.Add(name);
                    text.Append('?');
                    i = end;
                    continue;
                }
            }
            text.Append(c);
            i++;
        }
        return (text.ToString(), names);

        static bool IsNameStart(char ch) => char.IsLetter(ch) || ch == '_';
        static bool IsNamePart(char ch) => char.IsLetterOrDigit(ch) || ch is '_' or '#' or '$' or '@';
    }

    // The index after the literal, delimited identifier or comment starting at i, or i.
    private static int SkipQuotedOrComment(string sql, int i)
    {
        char c = sql[i];
        if (c == '\'' || c == '"')
        {
            int close = i + 1;
            while (close < sql.Length)
            {
                if (sql[close] == c)
                {
                    if (close + 1 < sql.Length && sql[close + 1] == c) { close += 2; continue; }
                    return close + 1;
                }
                close++;
            }
            return sql.Length;
        }
        if (c == '-' && i + 1 < sql.Length && sql[i + 1] == '-')
        {
            int end = sql.IndexOfAny(new[] { '\r', '\n' }, i);
            return end < 0 ? sql.Length : end;
        }
        if (c == '/' && i + 1 < sql.Length && sql[i + 1] == '*')
        {
            int end = sql.IndexOf("*/", i + 2, StringComparison.Ordinal);
            return end < 0 ? sql.Length : end + 2;
        }
        return i;
    }

    /// <summary>
    /// Counts the <c>?</c> parameter markers in a statement, ignoring any inside string
    /// literals, delimited identifiers ("...") and comments. Throws for an unterminated
    /// literal, identifier or block comment.
    /// </summary>
    internal static int CountParameterMarkers(string sql)
    {
        int count = 0;
        for (int i = 0; i < sql.Length;)
        {
            char c = sql[i];
            if (c == '\'' || c == '"')
            {
                // A doubled delimiter ('' or "") is an escaped one.
                int close = i + 1;
                while (close < sql.Length)
                {
                    if (sql[close] == c)
                    {
                        if (close + 1 < sql.Length && sql[close + 1] == c) { close += 2; continue; }
                        break;
                    }
                    close++;
                }
                if (close >= sql.Length)
                    throw new InvalidOperationException($"The command text has an unterminated {(c == '\'' ? "string literal" : "delimited identifier")}.");
                i = close + 1;
            }
            else if (c == '-' && i + 1 < sql.Length && sql[i + 1] == '-')
            {
                int end = sql.IndexOfAny(new[] { '\r', '\n' }, i);
                i = end < 0 ? sql.Length : end;
            }
            else if (c == '/' && i + 1 < sql.Length && sql[i + 1] == '*')
            {
                int end = sql.IndexOf("*/", i + 2, StringComparison.Ordinal);
                if (end < 0)
                    throw new InvalidOperationException("The command text has an unterminated /* comment.");
                i = end + 2;
            }
            else
            {
                if (c == '?') count++;
                i++;
            }
        }
        return count;
    }

    /// <summary>
    /// Decides whether a statement only reads data, for read-only connections: it must be
    /// a single SELECT, VALUES or WITH query with no data-change table reference
    /// (SELECT ... FROM FINAL/NEW/OLD TABLE (INSERT ...)). Literals, delimited identifiers
    /// and comments are ignored. What functions the query calls do is caught on the server
    /// instead: see <see cref="ExecuteDbDataReaderAsync"/>.
    /// </summary>
    internal static bool IsReadOnlyQuery(string sql)
    {
        string text = SharpSeries.HostServer.SqlText.Mask(sql).TrimEnd(';').TrimEnd();
        if (text.Contains(';')) return false; // more than one statement

        string start = text.TrimStart('(', ' ', '\t', '\r', '\n');
        bool isQuery = System.Text.RegularExpressions.Regex.IsMatch(start, @"^(SELECT|VALUES|WITH)\b");
        bool changesData = System.Text.RegularExpressions.Regex.IsMatch(text, @"\b(FINAL|NEW|OLD)\s+TABLE\s*\(");
        return isQuery && !changesData;
    }
}
