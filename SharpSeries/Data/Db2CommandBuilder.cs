using System.Data;
using System.Data.Common;

namespace SharpSeries.Data;

/// <summary>
/// Generates the INSERT, UPDATE and DELETE commands of a <see cref="Db2DataAdapter"/> from
/// its single-table SELECT, using the columns' base table and key information the server
/// describes. UPDATE and DELETE need a primary key or unique column in the result, or use
/// optimistic concurrency over every column. Parameters use <c>?</c> markers.
/// </summary>
public sealed class Db2CommandBuilder : DbCommandBuilder
{
    /// <summary>Creates a builder; set <see cref="DataAdapter"/> to the adapter whose commands it should generate.</summary>
    public Db2CommandBuilder()
    {
        QuotePrefix = "\"";
        QuoteSuffix = "\"";
        CatalogSeparator = ".";
        SchemaSeparator = ".";
    }

    /// <summary>Creates a builder that generates the commands of <paramref name="adapter"/>.</summary>
    /// <param name="adapter">An adapter whose <see cref="Db2DataAdapter.SelectCommand"/> reads a single table.</param>
    public Db2CommandBuilder(Db2DataAdapter adapter) : this() => DataAdapter = adapter;

    /// <summary>The adapter whose INSERT, UPDATE and DELETE commands this builder generates when it updates.</summary>
    public new Db2DataAdapter? DataAdapter
    {
        get => (Db2DataAdapter?)base.DataAdapter;
        set => base.DataAdapter = value;
    }

    /// <summary>The generated INSERT command.</summary>
    public new Db2Command GetInsertCommand() => (Db2Command)base.GetInsertCommand();
    /// <summary>The generated INSERT command.</summary>
    /// <param name="useColumnsForParameterNames">True to name parameters after their columns, false for <c>@p1</c>, <c>@p2</c>, ...</param>
    public new Db2Command GetInsertCommand(bool useColumnsForParameterNames) => (Db2Command)base.GetInsertCommand(useColumnsForParameterNames);
    /// <summary>The generated UPDATE command.</summary>
    public new Db2Command GetUpdateCommand() => (Db2Command)base.GetUpdateCommand();
    /// <summary>The generated UPDATE command.</summary>
    /// <param name="useColumnsForParameterNames">True to name parameters after their columns, false for <c>@p1</c>, <c>@p2</c>, ...</param>
    public new Db2Command GetUpdateCommand(bool useColumnsForParameterNames) => (Db2Command)base.GetUpdateCommand(useColumnsForParameterNames);
    /// <summary>The generated DELETE command.</summary>
    public new Db2Command GetDeleteCommand() => (Db2Command)base.GetDeleteCommand();
    /// <summary>The generated DELETE command.</summary>
    /// <param name="useColumnsForParameterNames">True to name parameters after their columns, false for <c>@p1</c>, <c>@p2</c>, ...</param>
    public new Db2Command GetDeleteCommand(bool useColumnsForParameterNames) => (Db2Command)base.GetDeleteCommand(useColumnsForParameterNames);

    /// <summary>Wraps <paramref name="unquotedIdentifier"/> in double quotes, doubling any inside.</summary>
    public override string QuoteIdentifier(string unquotedIdentifier)
    {
        ArgumentNullException.ThrowIfNull(unquotedIdentifier);
        return "\"" + unquotedIdentifier.Replace("\"", "\"\"") + "\"";
    }

    /// <summary>Removes the double quotes <see cref="QuoteIdentifier"/> adds.</summary>
    public override string UnquoteIdentifier(string quotedIdentifier)
    {
        ArgumentNullException.ThrowIfNull(quotedIdentifier);
        if (quotedIdentifier.Length >= 2 && quotedIdentifier[0] == '"' && quotedIdentifier[^1] == '"')
            return quotedIdentifier[1..^1].Replace("\"\"", "\"");
        return quotedIdentifier;
    }

    // The server describes every marker's type when the statement is prepared.
    /// <inheritdoc/>
    protected override void ApplyParameterInfo(DbParameter parameter, DataRow row, StatementType statementType, bool whereClause) { }

    /// <inheritdoc/>
    protected override string GetParameterName(int parameterOrdinal) => "@p" + parameterOrdinal.ToString(System.Globalization.CultureInfo.InvariantCulture);

    /// <inheritdoc/>
    protected override string GetParameterName(string parameterName) => "@" + parameterName;

    /// <inheritdoc/>
    protected override string GetParameterPlaceholder(int parameterOrdinal) => "?";

    /// <inheritdoc/>
    protected override void SetRowUpdatingHandler(DbDataAdapter adapter)
    {
        if (adapter is not Db2DataAdapter db2)
            throw new ArgumentException("The adapter must be a Db2DataAdapter.", nameof(adapter));
        if (ReferenceEquals(adapter, base.DataAdapter))
            db2.RowUpdating -= OnRowUpdating;
        else
            db2.RowUpdating += OnRowUpdating;
    }

    private void OnRowUpdating(object? sender, Db2RowUpdatingEventArgs e) => RowUpdatingHandler(e);

    /// <summary>
    /// Reads a procedure's parameters from QSYS2.SYSPARMS into <paramref name="command"/>
    /// (CommandType.StoredProcedure, its CommandText the name, optionally schema-qualified).
    /// An unqualified name is looked up in the default schema, or with system naming in the
    /// library list. If the name is overloaded, the parameters of one of the procedures are
    /// read; qualify and name a procedure that is not overloaded to be sure which.
    /// </summary>
    /// <param name="command">An open connection's stored procedure command; its parameters are replaced.</param>
    /// <exception cref="InvalidOperationException">The command is not a stored procedure, its connection is not open, or no procedure has that name.</exception>
    public static void DeriveParameters(Db2Command command)
    {
        ArgumentNullException.ThrowIfNull(command);
        if (command.CommandType != CommandType.StoredProcedure)
            throw new InvalidOperationException("DeriveParameters needs CommandType.StoredProcedure.");
        if (command.Connection is not Db2Connection connection || connection.State != ConnectionState.Open)
            throw new InvalidOperationException("DeriveParameters needs an open connection.");

        var (schema, name) = SplitName(command.CommandText);

        // Find the procedure's specific name first. Unqualified, it is looked up in the
        // default schema; with system naming CURRENT SCHEMA is *LIBL, so in the library list,
        // first library first.
        string? specificSchema = null, specificName = null;
        using (var find = connection.CreateCommand())
        {
            find.Transaction = command.Transaction;
            find.CommandText = schema == null
                ? "SELECT R.SPECIFIC_SCHEMA, R.SPECIFIC_NAME FROM QSYS2.SYSPROCS R LEFT JOIN QSYS2.LIBRARY_LIST_INFO L ON L.SCHEMA_NAME = R.ROUTINE_SCHEMA WHERE R.ROUTINE_NAME = ? AND (R.ROUTINE_SCHEMA = CURRENT SCHEMA OR (CURRENT SCHEMA = '*LIBL' AND L.SCHEMA_NAME IS NOT NULL)) ORDER BY L.ORDINAL_POSITION FETCH FIRST 1 ROW ONLY"
                : "SELECT SPECIFIC_SCHEMA, SPECIFIC_NAME FROM QSYS2.SYSPROCS WHERE ROUTINE_NAME = ? AND ROUTINE_SCHEMA = ? FETCH FIRST 1 ROW ONLY";
            find.Parameters.Add(new Db2Parameter { Value = name });
            if (schema != null) find.Parameters.Add(new Db2Parameter { Value = schema });
            using var found = find.ExecuteReader();
            if (found.Read())
            {
                specificSchema = found.GetString(0).Trim();
                specificName = found.GetString(1).Trim();
            }
        }
        if (specificSchema == null)
            throw new InvalidOperationException(schema == null
                ? $"Procedure {name} was not found in the default schema or library list."
                : $"Procedure {schema}.{name} was not found.");

        using var query = connection.CreateCommand();
        query.Transaction = command.Transaction;
        query.CommandText = "SELECT PARAMETER_NAME, PARAMETER_MODE, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, NUMERIC_SCALE FROM QSYS2.SYSPARMS WHERE SPECIFIC_SCHEMA = ? AND SPECIFIC_NAME = ? ORDER BY ORDINAL_POSITION";
        query.Parameters.Add(new Db2Parameter { Value = specificSchema });
        query.Parameters.Add(new Db2Parameter { Value = specificName });

        command.Parameters.Clear();
        using var reader = query.ExecuteReader();
        while (reader.Read())
        {
            var p = new Db2Parameter
            {
                ParameterName = reader.IsDBNull(0) ? "" : reader.GetString(0).Trim(),
                Direction = reader.GetString(1).Trim() switch
                {
                    "OUT" => ParameterDirection.Output,
                    "INOUT" => ParameterDirection.InputOutput,
                    _ => ParameterDirection.Input,
                },
                DbType = SchemaCollections.DbTypeFor(reader.GetString(2).Trim()),
            };
            if (!reader.IsDBNull(3)) p.Size = Convert.ToInt32(reader.GetValue(3), System.Globalization.CultureInfo.InvariantCulture);
            if (!reader.IsDBNull(4)) p.Precision = Convert.ToByte(reader.GetValue(4), System.Globalization.CultureInfo.InvariantCulture);
            if (!reader.IsDBNull(5)) p.Scale = Convert.ToByte(reader.GetValue(5), System.Globalization.CultureInfo.InvariantCulture);
            command.Parameters.Add(p);
        }
    }

    // NAME, SCHEMA.NAME, "Mixed".NAME, LIB/NAME: unquoted parts upper-cased.
    internal static (string? Schema, string Name) SplitName(string text)
    {
        var parts = new List<string>();
        var current = new System.Text.StringBuilder();
        bool quoted = false;
        bool wasQuoted = false;
        text = text.Trim();
        for (int i = 0; i < text.Length; i++)
        {
            char c = text[i];
            if (c == '"')
            {
                if (quoted && i + 1 < text.Length && text[i + 1] == '"') { current.Append('"'); i++; continue; }
                quoted = !quoted;
                wasQuoted = true;
                continue;
            }
            if (!quoted && (c == '.' || c == '/'))
            {
                parts.Add(wasQuoted ? current.ToString() : current.ToString().ToUpperInvariant());
                current.Clear();
                wasQuoted = false;
                continue;
            }
            current.Append(c);
        }
        parts.Add(wasQuoted ? current.ToString() : current.ToString().ToUpperInvariant());
        return parts.Count >= 2 ? (parts[^2], parts[^1]) : (null, parts[0]);
    }
}
