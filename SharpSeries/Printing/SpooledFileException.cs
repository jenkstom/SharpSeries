namespace SharpSeries.Printing;

/// <summary>
/// The exception thrown when the IBM i network print server rejects a spooled file
/// request. Carries the server return code and, when the server sent one, the CPF
/// message (e.g. CPF3303 for a spooled file that does not exist).
/// </summary>
public class SpooledFileException : Exception
{
    /// <summary>
    /// The network print server return code: 8 not authorized, 9 a CPF message,
    /// 0x1E spooled file not found, and so on.
    /// </summary>
    public int ReturnCode { get; }

    /// <summary>The CPF message ID the server reported, if any.</summary>
    public string? MessageId { get; }

    internal SpooledFileException(string message, int returnCode, string? messageId)
        : base(message)
    {
        ReturnCode = returnCode;
        MessageId = messageId;
    }

    internal static SpooledFileException Create(int returnCode, string? messageId, string? messageText, string operation)
    {
        string description = returnCode switch
        {
            0x0004 => "The network print server does not support this request.",
            0x0008 => "Not authorized.",
            0x0009 => messageText ?? "The request failed with a CPF message.",
            0x001E => "The spooled file was not found.",
            _ => messageText ?? "The network print request failed.",
        };
        string id = string.IsNullOrEmpty(messageId) ? "" : messageId + ": ";
        return new SpooledFileException(
            $"{id}{description} (operation: {operation}, server return code: 0x{returnCode:X4})",
            returnCode,
            string.IsNullOrEmpty(messageId) ? null : messageId);
    }
}
