// This file is a derivative work of JTOpen (NPConversation.java, SpooledFileImplRemote.java,
// SpooledFileListImplRemote.java, PrintObjectInputStreamImplRemote.java).
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 1997-2003 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.
// This file has been modified from the original.

using SharpSeries.Logging;
using SharpSeries.Network;
using SharpSeries.Printing;
using static SharpSeries.HostServer.NetworkPrintExecutor;

namespace SharpSeries.HostServer;

/// <summary>
/// Manages the conversation with the IBM i network print server (QNPSERVS, service
/// "as-netprt"): sign-on is inherited from <see cref="HostServerSessionBase"/>; after it
/// the client exchanges CCSIDs with the server, as JTOpen's NPConversation does, so text
/// attributes can be converted. Requests and replies are built by <see cref="NetworkPrintExecutor"/>.
/// </summary>
internal class NetworkPrintConnectionManager : HostServerSessionBase
{
    protected override ushort ServerId => NetworkPrintExecutor.ServerId;
    protected override string ServiceName => "as-netprt";
    protected override int FallbackPort => 8474;

    private int _correlation = 10;

    /// <summary>The CCSID the server uses for text attributes (37 until the server says otherwise).</summary>
    public int ServerCcsid { get; private set; } = 37;

    /// <summary>Connects, signs on and retrieves the server's CCSID.</summary>
    public override async Task ConnectAndAuthenticateAsync(string host, string user, string password, CancellationToken cancellationToken = default)
    {
        await base.ConnectAndAuthenticateAsync(host, user, password, cancellationToken).ConfigureAwait(false);
        await ExchangeCcsidAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Attaches to an already connected stream, skipping sign-on (unit tests).</summary>
    internal void AttachForTest(HostServerStream stream) => _stream = stream;

    /// <summary>
    /// Tells the server the client CCSID (13488) and asks for its own, which is then used
    /// for every text attribute.
    /// </summary>
    internal async Task ExchangeCcsidAsync(CancellationToken cancellationToken)
    {
        var reply = await RequestAsync(ObjectNpServer, ActionRetrieveAttributes, "exchange CCSIDs", cancellationToken,
            (CpAttributeValue, EncodeAttributeValues(new Dictionary<int, object> { [AttrServerCcsid] = 13488 }, ServerCcsid)),
            (CpAttributeList, EncodeAttributeList(new[] { AttrServerCcsid }))).ConfigureAwait(false);
        var values = reply.Get(CpAttributeValue);
        if (values != null && DecodeAttributeValues(values, ServerCcsid).TryGetValue(AttrServerCcsid, out var c) && c is int ccsid && ccsid > 0)
            ServerCcsid = ccsid;
        Db2Logger.Debug($"[{nameof(NetworkPrintConnectionManager)}] Network print server CCSID: {ServerCcsid}");
    }

    /// <summary>Lists spooled files matching the filter.</summary>
    internal async Task<List<SpooledFileInfo>> ListSpooledFilesAsync(SpooledFileFilter? filter, CancellationToken cancellationToken)
    {
        var selection = new Dictionary<int, object>();
        if (!string.IsNullOrEmpty(filter?.User)) selection[AttrJobUser] = filter.User.ToUpperInvariant();
        if (!string.IsNullOrEmpty(filter?.OutputQueue))
        {
            string lib = string.IsNullOrEmpty(filter.OutputQueueLibrary) ? "*LIBL" : filter.OutputQueueLibrary.ToUpperInvariant();
            selection[AttrOutQueueLibrary] = lib == "*ALL" ? "" : lib;
            selection[AttrOutQueue] = filter.OutputQueue.ToUpperInvariant();
        }
        if (!string.IsNullOrEmpty(filter?.FormType)) selection[AttrFormType] = filter.FormType;
        if (!string.IsNullOrEmpty(filter?.UserData)) selection[AttrUserData] = filter.UserData;

        var packet = BuildRequest(ObjectSpooledFile, ActionList, NextCorrelation(),
            (CpSelection, selection.Count > 0 ? EncodeAttributeValues(selection, ServerCcsid) : Array.Empty<byte>()),
            (CpAttributeList, EncodeAttributeList(ListAttributes)));
        await SendPacketAsync(packet, cancellationToken).ConfigureAwait(false);

        var result = new List<SpooledFileInfo>();
        SpooledFileException? failure = null;
        while (true)
        {
            var raw = await ReceiveReplyAsync((ushort)(ObjectSpooledFile | 0x8000), cancellationToken).ConfigureAwait(false);
            var reply = ParseReply(raw);
            if (reply.ReturnCode == RcOk)
            {
                var attrs = new Dictionary<int, object>();
                foreach (var cp in new[] { CpSpooledFileId, CpAttributeValue })
                {
                    var data = reply.Get(cp);
                    if (data == null) continue;
                    foreach (var kv in DecodeAttributeValues(data, ServerCcsid))
                        attrs.TryAdd(kv.Key, kv.Value);
                }
                if (attrs.ContainsKey(AttrSpooledFile))
                    result.Add(ToInfo(attrs));
            }
            else if (reply.ReturnCode != RcEmptyList)
            {
                failure ??= ToException(reply, "list spooled files");
            }
            // Read every reply, even after a failure, so the session stays in step.
            if (!reply.MoreReplies) break;
        }
        if (failure != null) throw failure;
        return result;
    }

    /// <summary>Holds, releases or deletes a spooled file.</summary>
    internal async Task ControlAsync(SpooledFileInfo file, ushort action, string operation, CancellationToken cancellationToken, string? holdType = null)
    {
        var attrs = holdType != null
            ? EncodeAttributeValues(new Dictionary<int, object> { [AttrHoldType] = holdType }, ServerCcsid)
            : Array.Empty<byte>();
        await RequestAsync(ObjectSpooledFile, action, operation, cancellationToken,
            (CpSpooledFileId, EncodeId(file)), (CpAttributeValue, attrs)).ConfigureAwait(false);
    }

    /// <summary>Opens a spooled file for reading; returns the handle code point.</summary>
    internal async Task<byte[]> OpenAsync(SpooledFileInfo file, CancellationToken cancellationToken)
    {
        var reply = await RequestAsync(ObjectSpooledFile, ActionOpen, "open spooled file", cancellationToken,
            (CpSpooledFileId, EncodeId(file)),
            (CpSelection, EncodeAttributeValues(new Dictionary<int, object> { [AttrPrecomputeNumBytes] = "*YES" }, ServerCcsid))).ConfigureAwait(false);
        return reply.Get(CpSpooledFileHandle)
            ?? throw new InvalidDataException("The network print server did not return a spooled file handle.");
    }

    /// <summary>Reads up to <paramref name="max"/> bytes; an empty array at the end of the file.</summary>
    internal async Task<byte[]> ReadAsync(byte[] handle, int max, CancellationToken cancellationToken)
    {
        var reply = await RequestAsync(ObjectSpooledFile, ActionRead, "read spooled file", cancellationToken,
            (CpSpooledFileHandle, handle),
            (CpAttributeValue, EncodeAttributeValues(new Dictionary<int, object> { [AttrNumBytes] = max }, ServerCcsid))).ConfigureAwait(false);
        if (reply.ReturnCode == RcReadEof) return Array.Empty<byte>();
        return reply.Get(CpData) ?? Array.Empty<byte>();
    }

    /// <summary>Closes an open spooled file handle.</summary>
    internal Task CloseAsync(byte[] handle, CancellationToken cancellationToken)
        => RequestAsync(ObjectSpooledFile, ActionClose, "close spooled file", cancellationToken, (CpSpooledFileHandle, handle));

    /// <summary>
    /// Sends one request and reads its single reply. Return codes that are not failures
    /// (OK, read incomplete, end of file, empty list) come back to the caller; the rest throw.
    /// </summary>
    private async Task<Reply> RequestAsync(ushort objectType, ushort action, string operation, CancellationToken cancellationToken, params (ushort, byte[])[] codePoints)
    {
        var packet = BuildRequest(objectType, action, NextCorrelation(), codePoints);
        await SendPacketAsync(packet, cancellationToken).ConfigureAwait(false);
        var reply = ParseReply(await ReceiveReplyAsync((ushort)(objectType | 0x8000), cancellationToken).ConfigureAwait(false));
        if (reply.MoreReplies)
            throw new InvalidDataException($"Unexpected multi-part reply to '{operation}'.");
        if (reply.ReturnCode is RcOk or RcReadIncomplete or RcReadEof or RcEmptyList)
            return reply;
        throw ToException(reply, operation);
    }

    private SpooledFileException ToException(Reply reply, string operation)
    {
        string? id = null, text = null;
        var values = reply.Get(CpAttributeValue);
        if (values != null)
        {
            var attrs = DecodeAttributeValues(values, ServerCcsid);
            id = attrs.GetValueOrDefault(AttrMessageId) as string;
            text = attrs.GetValueOrDefault(AttrMessageText) as string;
        }
        return SpooledFileException.Create(reply.ReturnCode, id?.Trim(), text?.Trim(), operation);
    }

    /// <summary>Encodes the spooled file's identity as the ID code point body.</summary>
    internal byte[] EncodeId(SpooledFileInfo f)
    {
        var id = new Dictionary<int, object>
        {
            [AttrSpooledFile] = f.Name,
            [AttrSpooledFileNumber] = f.Number,
            [AttrJobName] = f.JobName,
            [AttrJobUser] = f.JobUser,
            [AttrJobNumber] = f.JobNumber,
        };
        if (!string.IsNullOrEmpty(f.JobSystem)) id[AttrJobSystem] = f.JobSystem;
        if (!string.IsNullOrEmpty(f.RawDate)) id[AttrDate] = f.RawDate;
        if (!string.IsNullOrEmpty(f.RawTime)) id[AttrTime] = f.RawTime;
        return EncodeAttributeValues(id, ServerCcsid);
    }

    internal static SpooledFileInfo ToInfo(Dictionary<int, object> a)
    {
        string? S(int id) => (a.GetValueOrDefault(id) as string)?.TrimEnd();
        int? I(int id) => a.GetValueOrDefault(id) as int?;
        string? date = S(AttrDate), time = S(AttrTime);
        return new SpooledFileInfo(S(AttrSpooledFile) ?? "", I(AttrSpooledFileNumber) ?? 0, S(AttrJobName) ?? "", S(AttrJobUser) ?? "", S(AttrJobNumber) ?? "")
        {
            JobSystem = S(AttrJobSystem),
            Status = S(AttrStatus),
            Pages = I(AttrPages),
            CreatedAt = SpooledFileInfo.ParseDateTime(date, time),
            OutputQueue = S(AttrOutQueue),
            OutputQueueLibrary = S(AttrOutQueueLibrary),
            FormType = S(AttrFormType),
            UserData = S(AttrUserData),
            RawDate = date,
            RawTime = time,
        };
    }

    private uint NextCorrelation() => (uint)Interlocked.Increment(ref _correlation);
}
