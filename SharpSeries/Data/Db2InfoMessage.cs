namespace SharpSeries.Data;

/// <summary>An SQL warning the server returned with a statement that succeeded.</summary>
/// <param name="SqlCode">The positive SQLCODE, such as 445 (a value was truncated).</param>
/// <param name="SqlState">The SQLSTATE, such as 01004.</param>
/// <param name="MessageId">The IBM i message ID, such as SQL0445, if the server sent one.</param>
/// <param name="Message">The server's first-level message text.</param>
public sealed record Db2Warning(int SqlCode, string SqlState, string? MessageId, string Message)
{
    /// <inheritdoc/>
    public override string ToString() => MessageId != null ? $"{MessageId}: {Message} (SQLSTATE {SqlState}, SQLCODE {SqlCode})" : $"{Message} (SQLSTATE {SqlState}, SQLCODE {SqlCode})";
}

/// <summary>The arguments of <see cref="Db2Connection.InfoMessage"/>.</summary>
public sealed class Db2InfoMessageEventArgs : EventArgs
{
    internal Db2InfoMessageEventArgs(Db2Warning warning) => Warning = warning;

    /// <summary>The warning.</summary>
    public Db2Warning Warning { get; }

    /// <summary>The warning's message text.</summary>
    public string Message => Warning.Message;
}
