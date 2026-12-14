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
{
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
        set => _commandText = value;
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
        set => _commandType = value;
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
    /// Gets the collection of <see cref="DbParameter"/> objects.
    /// Parameter substitution currently implements a client-side rewrite of ? markers into formatted literals.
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
    /// Typically used for INSERT, UPDATE, or DELETE statements.
    /// </summary>
    /// <returns>The number of rows affected.</returns>
    /// <exception cref="InvalidOperationException">
    /// Thrown if the connection is missing, closed, or set to read-only mode.
    /// </exception>
    /// <exception cref="TimeoutException">The statement ran longer than <see cref="CommandTimeout"/>.</exception>
    public override int ExecuteNonQuery() => ExecuteNonQueryAsync(CancellationToken.None).GetAwaiter().GetResult();

    /// <summary>
    /// Asynchronously executes a statement and returns the number of rows affected.
    /// Cancelling the token cancels the statement on the server.
    /// </summary>
    public override Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken)
    {
        var db2conn = OpenConnection();

        // Prevent modification commands if the connection is in read-only mode
        if (db2conn.IsReadOnly)
            throw new InvalidOperationException("Connection is read-only. ExecuteNonQuery is not allowed.");

        string sql = ResolveSql();
        return RunAsync(db2conn, (manager, ct) => manager.ExecuteSqlAsync(sql, ct), cancellationToken);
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
        await using var reader = await ExecuteDbDataReaderAsync(CommandBehavior.Default, cancellationToken).ConfigureAwait(false);
        if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false) && reader.FieldCount > 0)
            return reader.GetValue(0);
        return null;
    }

    /// <summary>
    /// Checks that the command can run: an open connection, and (with parameters) as many
    /// parameter markers as parameters. Statements are prepared by the server each time
    /// they run; there is no separate server-side prepared statement to create here.
    /// </summary>
    public override void Prepare()
    {
        OpenConnection();
        ResolveSql();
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
    /// token cancels the query on the server.
    /// </summary>
    protected override async Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken)
    {
        var db2conn = OpenConnection();
        string sql = ResolveSql();

        if (db2conn.IsReadOnly && !IsReadOnlyQuery(sql))
            throw new InvalidOperationException("Connection is read-only. Only a single SELECT, VALUES or WITH query that does not change data is allowed.");

        var manager = db2conn.HostServerManager!;
        var res = await RunAsync(db2conn, (m, ct) => m.OpenQueryAsync(sql, ct), cancellationToken).ConfigureAwait(false);
        return new Db2DataReader(res, manager);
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
    /// abandoned, which marks the session broken.
    /// </summary>
    private async Task<T> RunAsync<T>(Db2Connection connection, Func<SharpSeries.HostServer.HostServerConnectionManager, CancellationToken, Task<T>> operation, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var manager = connection.HostServerManager!;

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
    /// Computes the final SQL string to send to the host server.
    /// Handles <see cref="CommandType.StoredProcedure"/> conversion, checks for parameters, 
    /// and invokes <see cref="SubstituteParameters"/> if parameters are present.
    /// </summary>
    private string ResolveSql()
    {
        string sql = _commandText;

        // If defined as StoredProcedure, wrap the text into standard CALL syntax
        if (_commandType == CommandType.StoredProcedure)
        {
            if (_parameters.Count > 0)
                sql = $"CALL {sql}({string.Join(", ", Enumerable.Range(0, _parameters.Count).Select(_ => "?"))})";
            else
                sql = $"CALL {sql}()";
        }

        // Fast path: if no parameters, return plain text
        if (_parameters.Count == 0)
            return sql;

        // Otherwise inject parameters inline
        var parameters = new DbParameter[_parameters.Count];
        for (int i = 0; i < parameters.Length; i++)
            parameters[i] = _parameters[i];
        return SubstituteParameters(sql, parameters);
    }

    /// <summary>
    /// Replaces each <c>?</c> parameter marker in <paramref name="sql"/> with a SQL literal
    /// for the matching parameter value. Markers inside string literals, delimited
    /// identifiers ("..."), line comments (-- ...) and block comments (/* ... */) are left alone.
    /// Throws when the number of markers differs from the number of parameters, rather
    /// than silently sending a statement that does not mean what the caller wrote.
    /// NOTE: This is client-side substitution, not server-side binding. String values are
    /// escaped with <see cref="QuoteString"/>, and the statement text is sent to the server
    /// as UTF-16 so no client-side code page conversion can alter the escaped literal.
    /// </summary>
    internal static string SubstituteParameters(string sql, IReadOnlyList<DbParameter> parameters)
    {
        var result = new StringBuilder(sql.Length + parameters.Count * 32);
        int paramIndex = 0;
        int i = 0;

        while (i < sql.Length)
        {
            char c = sql[i];

            if (c == '\'' || c == '"')
            {
                // String literal or delimited identifier: copy through to the matching
                // closing delimiter. A doubled delimiter ('' or "") is an escaped one.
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
                result.Append(sql, i, close - i + 1);
                i = close + 1;
            }
            else if (c == '-' && i + 1 < sql.Length && sql[i + 1] == '-')
            {
                // Line comment: runs to the end of the line.
                int end = sql.IndexOfAny(new[] { '\r', '\n' }, i);
                if (end < 0) end = sql.Length;
                result.Append(sql, i, end - i);
                i = end;
            }
            else if (c == '/' && i + 1 < sql.Length && sql[i + 1] == '*')
            {
                // Block comment.
                int end = sql.IndexOf("*/", i + 2, StringComparison.Ordinal);
                if (end < 0)
                    throw new InvalidOperationException("The command text has an unterminated /* comment.");
                result.Append(sql, i, end + 2 - i);
                i = end + 2;
            }
            else if (c == '?')
            {
                if (paramIndex >= parameters.Count)
                    throw new InvalidOperationException($"The command text has more parameter markers than the {parameters.Count} parameter(s) supplied.");
                result.Append(FormatParameterValue(parameters[paramIndex]));
                paramIndex++;
                i++;
            }
            else
            {
                result.Append(c);
                i++;
            }
        }

        if (paramIndex != parameters.Count)
            throw new InvalidOperationException($"The command text has {paramIndex} parameter marker(s) but {parameters.Count} parameter(s) were supplied.");

        return result.ToString();
    }

    /// <summary>
    /// Decides whether a statement only reads data, for read-only connections: it must be
    /// a single SELECT, VALUES or WITH query with no data-change table reference
    /// (SELECT ... FROM FINAL/NEW/OLD TABLE (INSERT ...)). Literals, delimited identifiers
    /// and comments are ignored. Functions or procedures with side effects that a query
    /// calls cannot be detected; restrict those with object authority on the server.
    /// </summary>
    internal static bool IsReadOnlyQuery(string sql)
    {
        // Mask literals, delimited identifiers and comments so their contents cannot match.
        var masked = new StringBuilder(sql.Length);
        for (int i = 0; i < sql.Length;)
        {
            char c = sql[i];
            if (c == '\'' || c == '"')
            {
                int close = i + 1;
                while (close < sql.Length && !(sql[close] == c && !(close + 1 < sql.Length && sql[close + 1] == c)))
                    close += sql[close] == c ? 2 : 1;
                masked.Append(c == '"' ? " X " : " '' ");
                i = Math.Min(close + 1, sql.Length);
            }
            else if (c == '-' && i + 1 < sql.Length && sql[i + 1] == '-')
            {
                int end = sql.IndexOfAny(new[] { '\r', '\n' }, i);
                i = end < 0 ? sql.Length : end;
                masked.Append(' ');
            }
            else if (c == '/' && i + 1 < sql.Length && sql[i + 1] == '*')
            {
                int end = sql.IndexOf("*/", i + 2, StringComparison.Ordinal);
                i = end < 0 ? sql.Length : end + 2;
                masked.Append(' ');
            }
            else
            {
                masked.Append(char.ToUpperInvariant(c));
                i++;
            }
        }

        string text = masked.ToString().Trim().TrimEnd(';').TrimEnd();
        if (text.Contains(';')) return false; // more than one statement

        string start = text.TrimStart('(', ' ', '\t', '\r', '\n');
        bool isQuery = System.Text.RegularExpressions.Regex.IsMatch(start, @"^(SELECT|VALUES|WITH)\b");
        bool changesData = System.Text.RegularExpressions.Regex.IsMatch(text, @"\b(FINAL|NEW|OLD)\s+TABLE\s*\(");
        return isQuery && !changesData;
    }

    /// <summary>
    /// Characters other than the ASCII apostrophe that Unicode compatibility normalization
    /// (NFKC) folds into an apostrophe. A converter on either side of the wire may turn
    /// one of these into a real apostrophe after escaping, ending the literal early
    /// (CCSID 37 best-fit maps U+FF07 to 0x7D, for example). They are escaped like an
    /// apostrophe. The unit tests check this list against a full scan of the BMP.
    /// </summary>
    internal static readonly char[] ApostropheLookalikes = { '\uFF07' };

    /// <summary>
    /// Formats a string as a single-quoted SQL literal. Apostrophes are doubled, and
    /// apostrophe lookalikes are replaced by an escaped apostrophe ('').
    /// </summary>
    internal static string QuoteString(string value)
    {
        var sb = new StringBuilder(value.Length + 2);
        sb.Append('\'');
        foreach (char ch in value)
        {
            if (ch == '\'' || Array.IndexOf(ApostropheLookalikes, ch) >= 0)
                sb.Append("''");
            else
                sb.Append(ch);
        }
        sb.Append('\'');
        return sb.ToString();
    }

    /// <summary>
    /// Converts a .NET object value found in a <see cref="DbParameter"/> into 
    /// its Db2 SQL literal, including proper escaping for strings and dates.
    /// Every format is culture-invariant.
    /// </summary>
    internal static string FormatParameterValue(DbParameter param)
    {
        if (param.Value == null || param.Value == DBNull.Value)
            return "NULL";

        var inv = CultureInfo.InvariantCulture;
        var val = param.Value;

        switch (val)
        {
            case string s: return QuoteString(s);
            case char ch: return QuoteString(ch.ToString());
            case int i: return i.ToString(inv);
            case long l: return l.ToString(inv);
            case short sh: return sh.ToString(inv);
            case byte by: return by.ToString(inv);
            case sbyte sb: return sb.ToString(inv);
            case ushort us: return us.ToString(inv);
            case uint ui: return ui.ToString(inv);
            case ulong ul: return ul.ToString(inv);
            case decimal d: return d.ToString(inv);
            case double dbl:
                if (!double.IsFinite(dbl)) throw new ArgumentException($"Parameter value {dbl} cannot be sent to Db2.", param.ParameterName);
                return dbl.ToString("R", inv);
            case float f:
                if (!float.IsFinite(f)) throw new ArgumentException($"Parameter value {f} cannot be sent to Db2.", param.ParameterName);
                return f.ToString("R", inv);
            case bool b: return b ? "'1'" : "'0'"; // Db2 generally treats boolean-like fields as single char or int 1/0
            case DateTime dt:
                if (param.DbType == DbType.Date)
                    return "'" + dt.ToString("yyyy-MM-dd", inv) + "'";
                if (param.DbType == DbType.Time)
                    return "'" + dt.ToString("HH.mm.ss", inv) + "'";
                return "'" + dt.ToString("yyyy-MM-dd-HH.mm.ss.ffffff", inv) + "'";
            case DateOnly date: return "'" + date.ToString("yyyy-MM-dd", inv) + "'";
            case TimeOnly time: return "'" + time.ToString("HH.mm.ss", inv) + "'";
            case byte[] bytes: return "X'" + Convert.ToHexString(bytes) + "'"; // Hexadecimal literals
            case Guid g: return "'" + g.ToString() + "'";
        }

        // Fallback for custom or unknown types: an invariant-culture string, escaped.
        return QuoteString(Convert.ToString(val, inv) ?? string.Empty);
    }
}
