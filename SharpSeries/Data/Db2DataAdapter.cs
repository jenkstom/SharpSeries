using System.Data;
using System.Data.Common;

namespace SharpSeries.Data;

/// <summary>
/// Fills a <see cref="DataSet"/> or <see cref="DataTable"/> from Db2 for i and writes its
/// changes back, through the <see cref="SelectCommand"/>, <see cref="InsertCommand"/>,
/// <see cref="UpdateCommand"/> and <see cref="DeleteCommand"/>. A
/// <see cref="Db2CommandBuilder"/> can generate the last three from a single-table SELECT.
/// </summary>
public sealed class Db2DataAdapter : DbDataAdapter
{
    /// <summary>Creates an adapter with no commands; set <see cref="SelectCommand"/> before filling.</summary>
    public Db2DataAdapter() { }

    /// <summary>Creates an adapter that fills from <paramref name="selectCommand"/>.</summary>
    /// <param name="selectCommand">The SELECT that fills the table.</param>
    public Db2DataAdapter(Db2Command selectCommand) => SelectCommand = selectCommand;

    /// <summary>Creates an adapter that runs <paramref name="selectCommandText"/> on <paramref name="connection"/>.</summary>
    /// <param name="selectCommandText">The SELECT that fills the table.</param>
    /// <param name="connection">The connection to run it on. The adapter opens and closes it if it is closed.</param>
    public Db2DataAdapter(string selectCommandText, Db2Connection connection)
        => SelectCommand = new Db2Command(selectCommandText, connection);

    /// <summary>Creates an adapter that runs <paramref name="selectCommandText"/> on a new connection.</summary>
    /// <param name="selectCommandText">The SELECT that fills the table.</param>
    /// <param name="connectionString">The connection string of the new <see cref="Db2Connection"/>, which the adapter opens and closes as needed.</param>
    public Db2DataAdapter(string selectCommandText, string connectionString)
        => SelectCommand = new Db2Command(selectCommandText, new Db2Connection(connectionString));

    /// <summary>Raised before a row's change is sent; <see cref="Db2CommandBuilder"/> uses it.</summary>
    public event EventHandler<Db2RowUpdatingEventArgs>? RowUpdating;

    /// <summary>Raised after a row's change is sent.</summary>
    public event EventHandler<Db2RowUpdatedEventArgs>? RowUpdated;

    /// <summary>The SELECT that <see cref="DbDataAdapter.Fill(DataSet)"/> runs.</summary>
    public new Db2Command? SelectCommand
    {
        get => (Db2Command?)base.SelectCommand;
        set => base.SelectCommand = value;
    }

    /// <summary>The command <see cref="DbDataAdapter.Update(DataSet)"/> runs for added rows.</summary>
    public new Db2Command? InsertCommand
    {
        get => (Db2Command?)base.InsertCommand;
        set => base.InsertCommand = value;
    }

    /// <summary>The command <see cref="DbDataAdapter.Update(DataSet)"/> runs for modified rows.</summary>
    public new Db2Command? UpdateCommand
    {
        get => (Db2Command?)base.UpdateCommand;
        set => base.UpdateCommand = value;
    }

    /// <summary>The command <see cref="DbDataAdapter.Update(DataSet)"/> runs for deleted rows.</summary>
    public new Db2Command? DeleteCommand
    {
        get => (Db2Command?)base.DeleteCommand;
        set => base.DeleteCommand = value;
    }

    /// <inheritdoc/>
    protected override RowUpdatingEventArgs CreateRowUpdatingEvent(DataRow dataRow, IDbCommand? command, StatementType statementType, DataTableMapping tableMapping)
        => new Db2RowUpdatingEventArgs(dataRow, command, statementType, tableMapping);

    /// <inheritdoc/>
    protected override RowUpdatedEventArgs CreateRowUpdatedEvent(DataRow dataRow, IDbCommand? command, StatementType statementType, DataTableMapping tableMapping)
        => new Db2RowUpdatedEventArgs(dataRow, command, statementType, tableMapping);

    /// <inheritdoc/>
    protected override void OnRowUpdating(RowUpdatingEventArgs value)
    {
        if (value is Db2RowUpdatingEventArgs args) RowUpdating?.Invoke(this, args);
    }

    /// <inheritdoc/>
    protected override void OnRowUpdated(RowUpdatedEventArgs value)
    {
        if (value is Db2RowUpdatedEventArgs args) RowUpdated?.Invoke(this, args);
    }
}

/// <summary>The arguments of <see cref="Db2DataAdapter.RowUpdating"/>.</summary>
public sealed class Db2RowUpdatingEventArgs : RowUpdatingEventArgs
{
    /// <summary>Creates the arguments for a row about to be sent.</summary>
    /// <param name="row">The row being updated.</param>
    /// <param name="command">The command that will send it.</param>
    /// <param name="statementType">Whether it is an INSERT, UPDATE or DELETE.</param>
    /// <param name="tableMapping">The table mapping in use.</param>
    public Db2RowUpdatingEventArgs(DataRow row, IDbCommand? command, StatementType statementType, DataTableMapping tableMapping)
        : base(row, command, statementType, tableMapping) { }

    /// <summary>The command that will send the row; a handler may replace it.</summary>
    public new Db2Command? Command
    {
        get => (Db2Command?)base.Command;
        set => base.Command = value;
    }
}

/// <summary>The arguments of <see cref="Db2DataAdapter.RowUpdated"/>.</summary>
public sealed class Db2RowUpdatedEventArgs : RowUpdatedEventArgs
{
    /// <summary>Creates the arguments for a row that was sent.</summary>
    /// <param name="row">The row that was updated.</param>
    /// <param name="command">The command that sent it.</param>
    /// <param name="statementType">Whether it was an INSERT, UPDATE or DELETE.</param>
    /// <param name="tableMapping">The table mapping in use.</param>
    public Db2RowUpdatedEventArgs(DataRow row, IDbCommand? command, StatementType statementType, DataTableMapping tableMapping)
        : base(row, command, statementType, tableMapping) { }

    /// <summary>The command that sent the row.</summary>
    public new Db2Command? Command => (Db2Command?)base.Command;
}
