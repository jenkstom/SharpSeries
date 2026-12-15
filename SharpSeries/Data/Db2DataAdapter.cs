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
    public Db2DataAdapter() { }

    public Db2DataAdapter(Db2Command selectCommand) => SelectCommand = selectCommand;

    public Db2DataAdapter(string selectCommandText, Db2Connection connection)
        => SelectCommand = new Db2Command(selectCommandText, connection);

    public Db2DataAdapter(string selectCommandText, string connectionString)
        => SelectCommand = new Db2Command(selectCommandText, new Db2Connection(connectionString));

    /// <summary>Raised before a row's change is sent; <see cref="Db2CommandBuilder"/> uses it.</summary>
    public event EventHandler<Db2RowUpdatingEventArgs>? RowUpdating;

    /// <summary>Raised after a row's change is sent.</summary>
    public event EventHandler<Db2RowUpdatedEventArgs>? RowUpdated;

    public new Db2Command? SelectCommand
    {
        get => (Db2Command?)base.SelectCommand;
        set => base.SelectCommand = value;
    }

    public new Db2Command? InsertCommand
    {
        get => (Db2Command?)base.InsertCommand;
        set => base.InsertCommand = value;
    }

    public new Db2Command? UpdateCommand
    {
        get => (Db2Command?)base.UpdateCommand;
        set => base.UpdateCommand = value;
    }

    public new Db2Command? DeleteCommand
    {
        get => (Db2Command?)base.DeleteCommand;
        set => base.DeleteCommand = value;
    }

    protected override RowUpdatingEventArgs CreateRowUpdatingEvent(DataRow dataRow, IDbCommand? command, StatementType statementType, DataTableMapping tableMapping)
        => new Db2RowUpdatingEventArgs(dataRow, command, statementType, tableMapping);

    protected override RowUpdatedEventArgs CreateRowUpdatedEvent(DataRow dataRow, IDbCommand? command, StatementType statementType, DataTableMapping tableMapping)
        => new Db2RowUpdatedEventArgs(dataRow, command, statementType, tableMapping);

    protected override void OnRowUpdating(RowUpdatingEventArgs value)
    {
        if (value is Db2RowUpdatingEventArgs args) RowUpdating?.Invoke(this, args);
    }

    protected override void OnRowUpdated(RowUpdatedEventArgs value)
    {
        if (value is Db2RowUpdatedEventArgs args) RowUpdated?.Invoke(this, args);
    }
}

/// <summary>The arguments of <see cref="Db2DataAdapter.RowUpdating"/>.</summary>
public sealed class Db2RowUpdatingEventArgs : RowUpdatingEventArgs
{
    public Db2RowUpdatingEventArgs(DataRow row, IDbCommand? command, StatementType statementType, DataTableMapping tableMapping)
        : base(row, command, statementType, tableMapping) { }

    public new Db2Command? Command
    {
        get => (Db2Command?)base.Command;
        set => base.Command = value;
    }
}

/// <summary>The arguments of <see cref="Db2DataAdapter.RowUpdated"/>.</summary>
public sealed class Db2RowUpdatedEventArgs : RowUpdatedEventArgs
{
    public Db2RowUpdatedEventArgs(DataRow row, IDbCommand? command, StatementType statementType, DataTableMapping tableMapping)
        : base(row, command, statementType, tableMapping) { }

    public new Db2Command? Command => (Db2Command?)base.Command;
}
