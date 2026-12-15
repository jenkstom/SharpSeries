namespace SharpSeries.Commands;

/// <summary>
/// Thrown when a CL command, program call or system API fails, or when the remote
/// command server rejects a request. <see cref="Messages"/> holds the messages the
/// server returned; <see cref="MessageId"/> is the last of them (normally the escape
/// message), e.g. CPF9801.
/// </summary>
public class CommandException : Exception
{
    /// <summary>The remote command server return code (e.g. 0x0400 command failed).</summary>
    public int ReturnCode { get; }

    /// <summary>The messages the server returned, oldest first; empty if none.</summary>
    public IReadOnlyList<HostMessage> Messages { get; }

    /// <summary>The ID of the last message, or null when there is none.</summary>
    public string? MessageId { get; }

    internal CommandException(string message, int returnCode, IReadOnlyList<HostMessage>? messages = null)
        : base(message)
    {
        ReturnCode = returnCode;
        Messages = messages ?? Array.Empty<HostMessage>();
        MessageId = Messages.Count > 0 && !string.IsNullOrWhiteSpace(Messages[^1].Id) ? Messages[^1].Id : null;
    }

    /// <summary>Builds the exception for a failed command or call, quoting its last message.</summary>
    internal static CommandException FromMessages(string what, int returnCode, IReadOnlyList<HostMessage> messages)
    {
        string detail = messages.Count > 0 ? messages[^1].ToString() : $"server return code 0x{returnCode:X4}";
        return new CommandException($"{what} failed: {detail}", returnCode, messages);
    }

    /// <summary>
    /// Describes a server return code that ends the request without messages (JTOpen
    /// RemoteCommandImplRemote.processReturnCode). Null for codes that are not errors.
    /// </summary>
    internal static string? DescribeError(int returnCode) => returnCode switch
    {
        0x0101 => "The exchange attributes request was not valid.",
        0x0102 => "The data stream level was not valid.",
        0x0103 => "The client version was not valid.",
        0x0200 or 0x0201 or 0x0202 or 0x0203 or 0x0205 => "The remote command server could not process the data stream.",
        0x0204 => "The remote command server hit a host resource error.",
        0x0300 => "The remote command server could not process its exit point.",
        0x0301 or 0x0302 => "The remote command server rejected the request as not valid.",
        0x0303 => "The command is too long, or the program call has too many parameters.",
        0x0304 => "An error occurred calling the remote command server's exit program.",
        0x0305 => "The remote command server's exit program denied the request.",
        0x0401 => "The CCSID of the command was not valid.",
        _ => null,
    };
}
