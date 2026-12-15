namespace SharpSeries.RecordAccess;

/// <summary>
/// The exception thrown when the IBM i DDM server rejects a record-level access request:
/// a host message such as CPF5009 (duplicate key) or CPF4128 (file not found), a failed
/// sign-on, or a DDM error reply such as a syntax or parameter check.
/// </summary>
public class RecordAccessException : Exception
{
    /// <summary>The CPF/CPD message ID the server sent, if any.</summary>
    public string? MessageId { get; }

    /// <summary>The DDM reply code point (e.g. 0x124C SYNTAXRM, 0xD201 S38MSGRM), or 0.</summary>
    public int CodePoint { get; }

    /// <summary>The SECCHK security check code for a failed sign-on (0x0F invalid password, ...), or 0.</summary>
    public int SecurityCheckCode { get; }

    internal RecordAccessException(string message, string? messageId = null, int codePoint = 0, int securityCheckCode = 0)
        : base(message)
    {
        MessageId = messageId;
        CodePoint = codePoint;
        SecurityCheckCode = securityCheckCode;
    }
}
