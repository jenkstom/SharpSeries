namespace SharpSeries.Commands;

/// <summary>IBM i message types (the 2-digit type code of QMHRCVM and the remote command server).</summary>
public enum HostMessageType
{
    /// <summary>Type not reported.</summary>
    Unknown = 0,
    /// <summary>Completion (01).</summary>
    Completion = 1,
    /// <summary>Diagnostic (02).</summary>
    Diagnostic = 2,
    /// <summary>Informational (04).</summary>
    Informational = 4,
    /// <summary>Inquiry (05).</summary>
    Inquiry = 5,
    /// <summary>Sender's copy (06).</summary>
    SendersCopy = 6,
    /// <summary>Request (08).</summary>
    Request = 8,
    /// <summary>Request with prompting (10).</summary>
    RequestWithPrompting = 10,
    /// <summary>Notify, exception already handled (14).</summary>
    Notify = 14,
    /// <summary>Escape, exception already handled (15).</summary>
    Escape = 15,
    /// <summary>Notify, exception not handled (16).</summary>
    NotifyNotHandled = 16,
    /// <summary>Escape, exception not handled (17).</summary>
    EscapeNotHandled = 17,
    /// <summary>Reply, not validity checked (21).</summary>
    ReplyNotValidityChecked = 21,
    /// <summary>Reply, validity checked (22).</summary>
    ReplyValidityChecked = 22,
    /// <summary>Reply, message default used (23).</summary>
    ReplyMessageDefaultUsed = 23,
    /// <summary>Reply, system default used (24).</summary>
    ReplySystemDefaultUsed = 24,
    /// <summary>Reply, from the system reply list (25).</summary>
    ReplyFromSystemReplyList = 25,
    /// <summary>Reply, from an exit program (26).</summary>
    ReplyFromExitProgram = 26,
}

/// <summary>
/// A message an IBM i program or command left in the job log (an AS400Message in JTOpen),
/// as returned by the remote command server.
/// </summary>
public sealed class HostMessage
{
    /// <summary>The message identifier, e.g. CPF9801; blank for an impromptu message.</summary>
    public string Id { get; init; } = "";

    /// <summary>The message type.</summary>
    public HostMessageType Type { get; init; }

    /// <summary>The severity, 0 to 99.</summary>
    public int Severity { get; init; }

    /// <summary>The first-level message text, with substitution data filled in.</summary>
    public string Text { get; init; } = "";

    /// <summary>
    /// The second-level (help) text, or null when the server did not return it: servers
    /// return it from data stream level 10 on (IBM i 5.4 and later).
    /// </summary>
    public string? SecondLevelText { get; init; }

    /// <summary>The message's substitution (replacement) data as the server sent it.</summary>
    public byte[] SubstitutionData { get; init; } = Array.Empty<byte>();

    /// <summary>The message file the message came from, e.g. QCPFMSG; blank if none.</summary>
    public string MessageFile { get; init; } = "";

    /// <summary>The library of the message file, e.g. QSYS; blank if none.</summary>
    public string MessageLibrary { get; init; } = "";

    /// <summary>The 4-byte message key, when the server returned one (data stream level 11 and later).</summary>
    public byte[]? Key { get; init; }

    /// <summary>"ID: text", or just the text for an impromptu message.</summary>
    public override string ToString() => string.IsNullOrWhiteSpace(Id) ? Text : $"{Id}: {Text}";
}
