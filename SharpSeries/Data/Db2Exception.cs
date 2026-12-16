using System.Data.Common;
using SharpSeries.HostServer;

namespace SharpSeries.Data;

/// <summary>
/// An error reported by the IBM i database server: a statement, commit or other request
/// it refused. Carries the server's message (ID and text), the SQLCODE and SQLSTATE from
/// the SQL communication area, and the host server's error class and return code.
/// </summary>
/// <remarks>
/// The message reads like "SQL0204: T1 in MYLIB type *FILE not found. (SQLSTATE 42704,
/// SQLCODE -204)". <see cref="SecondLevelText"/> holds the server's longer explanation
/// and recovery advice.
/// </remarks>
public sealed class Db2Exception : DbException
{
    private readonly string? _sqlState;

    /// <summary>Creates an exception. The provider raises these itself; construct one only to test code that handles them.</summary>
    /// <param name="message">The message, normally the server's first-level text with its codes.</param>
    /// <param name="sqlCode">The SQLCODE, negative for an error.</param>
    /// <param name="sqlState">The five-character SQLSTATE, or null.</param>
    /// <param name="messageId">The IBM i message ID, such as SQL0204.</param>
    /// <param name="secondLevelText">The server's longer explanation and recovery advice.</param>
    /// <param name="errorClass">The host server's error class.</param>
    /// <param name="returnCode">The host server's return code.</param>
    /// <param name="innerException">The exception that caused this one, if any.</param>
    public Db2Exception(string message, int sqlCode = 0, string? sqlState = null, string? messageId = null,
        string? secondLevelText = null, int errorClass = 0, int returnCode = 0, Exception? innerException = null)
        : base(message, innerException)
    {
        SqlCode = sqlCode;
        _sqlState = string.IsNullOrWhiteSpace(sqlState) ? null : sqlState;
        MessageId = messageId;
        SecondLevelText = secondLevelText;
        ErrorClass = errorClass;
        ReturnCode = returnCode;
        HResult = sqlCode != 0 ? sqlCode : returnCode;
    }

    /// <summary>The SQLCODE: negative for errors, such as -204 (object not found).</summary>
    public int SqlCode { get; }

    /// <summary>The five-character SQLSTATE, such as "42704"; null if the server sent none.</summary>
#if NET
    public override string? SqlState => _sqlState;
#else
    public string? SqlState => _sqlState;
#endif

    /// <summary>The IBM i message ID, such as "SQL0204" or "CPF2105"; null if the server sent none.</summary>
    public string? MessageId { get; }

    /// <summary>The message's second-level text: the cause and recovery, as DSPMSGD shows them.</summary>
    public string? SecondLevelText { get; }

    /// <summary>The host server error class: 1 for SQL errors, other values for host server errors.</summary>
    public int ErrorClass { get; }

    /// <summary>The host server return code: the SQLCODE for SQL errors (class 1 and 2).</summary>
    public int ReturnCode { get; }

    /// <summary>
    /// True for errors that may succeed if retried: lock and resource timeouts
    /// (SQLCODE -911, -913, -904) and deadlocks.
    /// </summary>
#if NET
    public override bool IsTransient => SqlCode is -911 or -913 or -904 || SqlState is "40001" or "57033" or "57011";
#else
    public bool IsTransient => SqlCode is -911 or -913 or -904 || SqlState is "40001" or "57033" or "57011";
#endif

    /// <summary>Builds the exception for a failed reply, preferring the server's own message.</summary>
    internal static Db2Exception FromReply(DbReply reply, string operation)
    {
        var sqlca = reply.SqlCa;
        int sqlCode = sqlca?.SqlCode is int code && code != 0
            ? code
            : reply.ErrorClass is 1 or 2 ? reply.ReturnCode : 0;
        string? sqlState = sqlca?.SqlState is { } s && s.Trim().Length == 5 && s != "00000" ? s : null;
        string? messageId = reply.MessageId;
        string? text = reply.FirstLevelText;

        var message = new System.Text.StringBuilder();
        if (text != null)
        {
            message.Append(messageId != null ? $"{messageId}: {text}" : text);
        }
        else
        {
            message.Append($"{operation} failed");
            if (messageId != null) message.Append($" with {messageId}");
            message.Append('.');
        }

        var codes = new List<string>();
        if (sqlState != null) codes.Add($"SQLSTATE {sqlState}");
        if (sqlCode != 0) codes.Add($"SQLCODE {sqlCode}");
        if (sqlCode == 0 || reply.ErrorClass is not (1 or 2)) codes.Add($"error class {reply.ErrorClass}, return code {reply.ReturnCode}");
        message.Append($" ({string.Join(", ", codes)})");

        return new Db2Exception(message.ToString(), sqlCode, sqlState, messageId, reply.SecondLevelText, reply.ErrorClass, reply.ReturnCode);
    }
}
