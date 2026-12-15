// This file is a derivative work of JTOpen (MessageQueue.java).
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 1997-2003 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.
// This file has been modified from the original.

using System.Globalization;
using SharpSeries.Commands;

namespace SharpSeries.SystemApi;

/// <summary>Which messages <see cref="MessageQueue.ReceiveAsync"/> selects (the QMHRCVM message type).</summary>
public enum MessageSelection
{
    /// <summary>Any type (*ANY): with a key, the message with that key; without, the first new message.</summary>
    Any,
    /// <summary>Completion messages (*COMP).</summary>
    Completion,
    /// <summary>Sender's copies (*COPY), with a key.</summary>
    Copy,
    /// <summary>Diagnostic messages (*DIAG).</summary>
    Diagnostic,
    /// <summary>The first message on the queue (*FIRST).</summary>
    First,
    /// <summary>Informational messages (*INFO).</summary>
    Informational,
    /// <summary>Inquiry messages (*INQ).</summary>
    Inquiry,
    /// <summary>The last message on the queue (*LAST).</summary>
    Last,
    /// <summary>The message after the one with the key (*NEXT).</summary>
    Next,
    /// <summary>The message before the one with the key (*PRV).</summary>
    Previous,
    /// <summary>The reply to the inquiry message with the key (*RPY).</summary>
    Reply,
}

/// <summary>What happens to a message once received (the QMHRCVM message action).</summary>
public enum ReceiveAction
{
    /// <summary>Mark it old (*OLD, the default).</summary>
    Old,
    /// <summary>Remove it from the queue (*REMOVE).</summary>
    Remove,
    /// <summary>Leave it as it was (*SAME).</summary>
    Same,
}

/// <summary>A message received from a message queue (format RCVM0200 of QMHRCVM).</summary>
public sealed class QueuedMessage
{
    /// <summary>The message ID; blank for an impromptu message.</summary>
    public string Id { get; init; } = "";

    /// <summary>The message type.</summary>
    public HostMessageType Type { get; init; }

    /// <summary>The severity, 0 to 99.</summary>
    public int Severity { get; init; }

    /// <summary>The 4-byte key that identifies the message on its queue.</summary>
    public byte[] Key { get; init; } = Array.Empty<byte>();

    /// <summary>The first-level text, substitution data filled in.</summary>
    public string Text { get; init; } = "";

    /// <summary>The second-level (help) text, or null.</summary>
    public string? SecondLevelText { get; init; }

    /// <summary>The substitution data.</summary>
    public byte[] SubstitutionData { get; init; } = Array.Empty<byte>();

    /// <summary>The message file the message was defined in; blank for an impromptu message.</summary>
    public string MessageFile { get; init; } = "";

    /// <summary>The library of the message file.</summary>
    public string MessageLibrary { get; init; } = "";

    /// <summary>The qualified name (number/user/name) of the job that sent the message.</summary>
    public string SendingJob { get; init; } = "";

    /// <summary>The user profile of the sending job.</summary>
    public string SendingUser { get; init; } = "";

    /// <summary>The program that sent the message.</summary>
    public string SendingProgram { get; init; } = "";

    /// <summary>When the message was sent (server local time), or null if the date could not be read.</summary>
    public DateTime? SentAt { get; init; }

    /// <summary>"ID: text", or just the text for an impromptu message.</summary>
    public override string ToString() => string.IsNullOrWhiteSpace(Id) ? Text : $"{Id}: {Text}";
}

/// <summary>
/// A message queue (*MSGQ): send informational messages with QMHSNDM and receive messages,
/// by type or by key, with QMHRCVM.
/// </summary>
public sealed class MessageQueue
{
    private const int ReceiverLength = 5120;
    private readonly CommandConnection _connection;
    private (string Name, string Library)? _resolved;

    /// <summary>Refers to message queue <paramref name="library"/>/<paramref name="name"/>.</summary>
    public MessageQueue(CommandConnection connection, string library, string name)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        ArgumentException.ThrowIfNullOrWhiteSpace(library);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        Library = library.Trim().ToUpperInvariant();
        Name = name.Trim().ToUpperInvariant();
    }

    /// <summary>
    /// The message queue of the connection's user profile (the queue named after the
    /// user, library *USER, as JTOpen's MessageQueue.CURRENT).
    /// </summary>
    public static MessageQueue ForCurrentUser(CommandConnection connection)
    {
        ArgumentNullException.ThrowIfNull(connection);
        return new MessageQueue(connection, "*USER", connection.UserName);
    }

    /// <summary>The library (or *USER, *LIBL).</summary>
    public string Library { get; }

    /// <summary>The queue name.</summary>
    public string Name { get; }

    /// <summary>
    /// Sends an impromptu informational message (*INFO) to the queue. Returns the message
    /// key the API returns (blanks unless the server reports one for informational messages).
    /// </summary>
    public async Task<byte[]> SendInformationalAsync(string text, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(text);
        int ccsid = await ApiCall.JobCcsidAsync(_connection, cancellationToken).ConfigureAwait(false);
        byte[] data = HostData.Text(text, ccsid: ccsid);
        var result = await ApiCall.CallAsync(_connection, "QMHSNDM",
        [
            ProgramParameter.Input(HostData.Text("", 7, ccsid)),            // message ID: blank for impromptu text
            ProgramParameter.Input(HostData.Text("", 20, ccsid)),           // message file
            ProgramParameter.Input(data),
            ProgramParameter.Input(HostData.Int32(data.Length)),
            ProgramParameter.Input(HostData.Text("*INFO", 10, ccsid)),
            ProgramParameter.Input(HostData.QualifiedName(Name, Library, ccsid)),
            ProgramParameter.Input(HostData.Int32(1)),
            ProgramParameter.Input(HostData.Text("", 20, ccsid)),           // reply queue
            ProgramParameter.Output(4),                                    // message key
            ApiCall.ErrorCode(),
        ], cancellationToken).ConfigureAwait(false);
        return result.GetOutput(8);
    }

    /// <summary>
    /// Receives a message (QMHRCVM). Returns null when no message matches.
    /// </summary>
    /// <param name="selection">Which message: by type, or relative to <paramref name="key"/>.</param>
    /// <param name="key">A 4-byte message key, or null.</param>
    /// <param name="action">Whether to mark the message old, remove it, or leave it.</param>
    /// <param name="waitSeconds">Seconds to wait for a message to arrive; 0 (the default) does not wait, -1 waits forever.</param>
    /// <param name="cancellationToken">Cancels the request (the session is then dropped).</param>
    public async Task<QueuedMessage?> ReceiveAsync(MessageSelection selection = MessageSelection.Any, byte[]? key = null, ReceiveAction action = ReceiveAction.Old,
        int waitSeconds = 0, CancellationToken cancellationToken = default)
    {
        if (key != null && key.Length != 4) throw new ArgumentException("A message key is 4 bytes.", nameof(key));
        int ccsid = await ApiCall.JobCcsidAsync(_connection, cancellationToken).ConfigureAwait(false);
        var (name, library) = await ResolveAsync(ccsid, cancellationToken).ConfigureAwait(false);
        var result = await ApiCall.CallAsync(_connection, "QMHRCVM",
        [
            ProgramParameter.Output(ReceiverLength),
            ProgramParameter.Input(HostData.Int32(ReceiverLength)),
            ProgramParameter.Input(HostData.Text("RCVM0200", 8, ccsid)),
            ProgramParameter.Input(HostData.QualifiedName(name, library, ccsid)),
            ProgramParameter.Input(HostData.Text(SelectionValue(selection), 10, ccsid)),
            ProgramParameter.Input(key ?? HostData.Text("", 4, ccsid)),
            ProgramParameter.Input(HostData.Int32(waitSeconds)),
            ProgramParameter.Input(HostData.Text(ActionValue(action), 10, ccsid)),
            ApiCall.ErrorCode(),
        ], cancellationToken).ConfigureAwait(false);
        return ParseRcvm0200(result.GetOutput(0), ccsid);
    }

    /// <summary>
    /// The queue's real name and library. QMHSNDM accepts library *USER for a user's message
    /// queue, but QMHRCVM does not, so for *USER the queue named in the user profile is looked
    /// up with QSYRUSRI USRI0300 (as JTOpen's MessageQueue does for CURRENT).
    /// </summary>
    private async Task<(string Name, string Library)> ResolveAsync(int ccsid, CancellationToken cancellationToken)
    {
        if (Library != "*USER") return (Name, Library);
        if (_resolved is { } known) return known;
        const int length = 1024;
        var result = await ApiCall.CallAsync(_connection, "QSYRUSRI",
        [
            ProgramParameter.Output(length),
            ProgramParameter.Input(HostData.Int32(length)),
            ProgramParameter.Input(HostData.Text("USRI0300", 8, ccsid)),
            ProgramParameter.Input(HostData.Text(Name, 10, ccsid)),
            ApiCall.ErrorCode(),
        ], cancellationToken).ConfigureAwait(false);
        byte[] r = result.GetOutput(0);
        string name = HostData.ReadText(r, 324, 10, ccsid).Trim();
        string library = HostData.ReadText(r, 334, 10, ccsid).Trim();
        _resolved = name.Length > 0 && library.Length > 0 ? (name, library) : (Name, "QUSRSYS");
        return _resolved.Value;
    }

    private static string SelectionValue(MessageSelection selection) => selection switch
    {
        MessageSelection.Any => "*ANY",
        MessageSelection.Completion => "*COMP",
        MessageSelection.Copy => "*COPY",
        MessageSelection.Diagnostic => "*DIAG",
        MessageSelection.First => "*FIRST",
        MessageSelection.Informational => "*INFO",
        MessageSelection.Inquiry => "*INQ",
        MessageSelection.Last => "*LAST",
        MessageSelection.Next => "*NEXT",
        MessageSelection.Previous => "*PRV",
        MessageSelection.Reply => "*RPY",
        _ => throw new ArgumentOutOfRangeException(nameof(selection)),
    };

    private static string ActionValue(ReceiveAction action) => action switch
    {
        ReceiveAction.Old => "*OLD",
        ReceiveAction.Remove => "*REMOVE",
        ReceiveAction.Same => "*SAME",
        _ => throw new ArgumentOutOfRangeException(nameof(action)),
    };

    /// <summary>Parses an RCVM0200 receiver; null when it reports no message (8 bytes returned, 0 available).</summary>
    internal static QueuedMessage? ParseRcvm0200(byte[] r, int ccsid)
    {
        int bytesReturned = HostData.ReadInt32(r, 0);
        int bytesAvailable = HostData.ReadInt32(r, 4);
        if (bytesReturned <= 8 && bytesAvailable == 0) return null;

        int dataLength = HostData.ReadInt32(r, 152);
        int textLength = HostData.ReadInt32(r, 160);
        int helpLength = HostData.ReadInt32(r, 168);
        int dataStart = 176;
        if (dataStart + dataLength + textLength + helpLength > r.Length)
            throw new InvalidDataException("The received message does not fit in the receiver.");
        byte[] substitution = r.AsSpan(dataStart, dataLength).ToArray();
        // An impromptu message's text comes back as its "substitution data".
        string text = textLength > 0 ? HostData.ReadText(r, dataStart + dataLength, textLength, ccsid) : HostData.ReadText(substitution, ccsid);
        string? help = helpLength > 0 ? HostData.ReadText(r, dataStart + dataLength + textLength, helpLength, ccsid) : null;

        string jobName = HostData.ReadText(r, 55, 10, ccsid);
        string jobUser = HostData.ReadText(r, 65, 10, ccsid);
        string jobNumber = HostData.ReadText(r, 75, 6, ccsid);
        return new QueuedMessage
        {
            Severity = HostData.ReadInt32(r, 8),
            Id = HostData.ReadText(r, 12, 7, ccsid),
            Type = (HostMessageType)((r[19] & 0x0F) * 10 + (r[20] & 0x0F)),
            Key = r.AsSpan(21, 4).ToArray(),
            MessageFile = HostData.ReadText(r, 25, 10, ccsid),
            MessageLibrary = HostData.ReadText(r, 45, 10, ccsid),
            SendingJob = $"{jobNumber}/{jobUser}/{jobName}",
            SendingUser = jobUser,
            SendingProgram = HostData.ReadText(r, 81, 12, ccsid),
            SentAt = ParseDateTime(HostData.ReadText(r, 97, 7, ccsid), HostData.ReadText(r, 104, 6, ccsid)),
            SubstitutionData = substitution,
            Text = text,
            SecondLevelText = help,
        };
    }

    // CYYMMDD (C: 0 = 19xx, 1 = 20xx) and HHMMSS.
    internal static DateTime? ParseDateTime(string cyymmdd, string hhmmss)
    {
        if (cyymmdd.Length != 7 || hhmmss.Length != 6) return null;
        string stamp = (cyymmdd[0] == '1' ? "20" : "19") + cyymmdd[1..] + hhmmss;
        return DateTime.TryParseExact(stamp, "yyyyMMddHHmmss", CultureInfo.InvariantCulture, DateTimeStyles.None, out var value) ? value : null;
    }
}
