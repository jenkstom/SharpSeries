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

    /// <summary>
    /// Attempts to cancel the execution of a <see cref="DbCommand"/>.
    /// NOTE: Not fully implemented. Usually requires issuing a socket interrupt command via DRDA.
    /// </summary>
    public override void Cancel()
    {
        // TODO: Issue an interrupt socket command
    }

    /// <summary>
    /// Executes a SQL statement against the connection and returns the number of rows affected.
    /// Typically used for INSERT, UPDATE, or DELETE statements.
    /// </summary>
    /// <returns>The number of rows affected.</returns>
    /// <exception cref="InvalidOperationException">
    /// Thrown if the connection is missing, closed, or set to read-only mode.
    /// </exception>
    public override int ExecuteNonQuery()
    {
        if (_dbConnection is not Db2Connection db2conn || db2conn.HostServerManager == null)
            throw new InvalidOperationException("Connection not set or closed");

        // Prevent modification commands if the connection is in read-only mode
        if (db2conn.IsReadOnly)
            throw new InvalidOperationException("Connection is read-only. ExecuteNonQuery is not allowed.");

        string sql = ResolveSql();
        // Dispatches the non-query command to the host server network manager
        return db2conn.HostServerManager.ExecuteSqlAsync(sql).GetAwaiter().GetResult();
    }

    /// <summary>
    /// Executes the query, and returns the first column of the first row in the result set returned by the query.
    /// Additional columns or rows are ignored.
    /// </summary>
    /// <returns>The first column of the first row in the result set, or null if the result set is empty.</returns>
    public override object? ExecuteScalar()
    {
        using var reader = ExecuteDbDataReader(CommandBehavior.Default);
        if (reader.Read() && reader.FieldCount > 0)
        {
            return reader.GetValue(0);
        }
        return null; // Return null if nothing found
    }

    /// <summary>
    /// Creates a prepared version of the command on the data source.
    /// NOTE: Optimization hook for future implementation using PRPSQLSTT DRDA command.
    /// </summary>
    public override void Prepare()
    {
        // TODO: Issue PRPSQLSTT early to pre-compile the SQL statement on the host server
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
    /// </summary>
    /// <param name="behavior">One of the <see cref="CommandBehavior"/> values.</param>
    /// <returns>A <see cref="DbDataReader"/> object.</returns>
    /// <exception cref="InvalidOperationException">Thrown if the connection is not set or is closed.</exception>
    protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior)
    {
        if (_dbConnection is not Db2Connection db2conn || db2conn.HostServerManager == null)
            throw new InvalidOperationException("Connection not set or closed");

        string sql = ResolveSql();
        
        // Execute the query synchronously over the underlying asynchronous host server API
        var res = db2conn.HostServerManager.OpenQueryAsync(sql).GetAwaiter().GetResult();
        
        // Wrap the network response into an ADO.NET DataReader
        return new Db2DataReader(res, db2conn.HostServerManager);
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
