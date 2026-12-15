// This file is a derivative work of JTOpen (IFSFileDescriptorImplRemote.java and
// IFSFileImplRemote.java).
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 1997-2010 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.
// This file has been modified from the original.

using SharpSeries.Encoding;
using SharpSeries.Ifs;
using SharpSeries.Logging;

namespace SharpSeries.HostServer;

/// <summary>
/// Manages the conversation with the IBM i File Host Server (service "as-file") that
/// gives access to the integrated file system. Sign-on is inherited from
/// <see cref="HostServerSessionBase"/>; on top of that this class performs the
/// exchange of attributes and issues the file requests built by <see cref="IfsExecutor"/>.
/// </summary>
internal class IfsConnectionManager : HostServerSessionBase
{
    protected override ushort ServerId => IfsExecutor.FileServerId;
    protected override string ServiceName => "as-file";

    // as-file listens on 8473 (9473 with TLS). Used only when the Server Mapper cannot be reached.
    protected override int FallbackPort => 8473;

    // Errors on any request come back as the return code reply.
    protected override ushort? AlternateReplyId => IfsExecutor.ReturnCodeReplyId;

    private uint _correlation;

    /// <summary>The datastream level the server agreed to (16 or more: 8-byte offsets and sizes).</summary>
    public int DatastreamLevel { get; private set; } = IfsExecutor.RequestedDatastreamLevel;

    /// <summary>The largest data block the server accepts in one write request.</summary>
    public int MaxDataBlockSize { get; private set; } = 1024;

    /// <summary>The CCSID path names are sent and received in (normally UTF-16, 1200).</summary>
    public int NameCcsid { get; private set; } = 1200;

    /// <summary>The CCSID owner names are decoded with (the connection's CCSID).</summary>
    public int SystemCcsid { get; set; } = 37;

    private uint NextCorrelation() => ++_correlation;

    /// <summary>
    /// Connects, signs on and exchanges attributes, which must be the first request on
    /// a new file server job (JTOpen IFSFileDescriptorImplRemote.connect()).
    /// </summary>
    public override async Task ConnectAndAuthenticateAsync(string host, string user, string password, CancellationToken cancellationToken = default)
    {
        await base.ConnectAndAuthenticateAsync(host, user, password, cancellationToken).ConfigureAwait(false);
        await ExchangeAttributesAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Exchanges attributes: asks for datastream level 16, GMT dates and UTF-16 path names,
    /// and records what the server agreed to.
    /// </summary>
    public async Task ExchangeAttributesAsync(CancellationToken cancellationToken = default)
    {
        var reply = await SendAsync(IfsExecutor.BuildExchangeAttributes(IfsExecutor.RequestedDatastreamLevel, NextCorrelation()),
            IfsExecutor.ExchangeAttributesReplyId, cancellationToken).ConfigureAwait(false);
        if (IfsExecutor.GetReplyId(reply) == IfsExecutor.ReturnCodeReplyId)
            throw IfsException.Create(IfsExecutor.ParseReturnCode(reply), null, "exchange attributes");

        var (level, maxBlock, ccsid) = IfsExecutor.ParseExchangeAttributes(reply);
        DatastreamLevel = level;
        // No sensible server limit is below 1 KB; cap the block at the read limit so a
        // "no limit" answer (0xFFFFFFFF) does not build one giant packet.
        MaxDataBlockSize = (int)Math.Clamp(maxBlock, 1024u, (uint)IfsExecutor.MaxBytesPerRead);
        NameCcsid = ccsid;
        Db2Logger.Debug($"[{nameof(IfsConnectionManager)}] File server datastream level {level}, max data block {maxBlock}, name CCSID {ccsid}.");
    }

    /// <summary>Encodes a path name in the CCSID agreed with the server.</summary>
    public byte[] EncodeName(string name) => CcsidConverter.GetBytes(NameEncodingCcsid, name);

    /// <summary>Decodes a path name sent by the server.</summary>
    public string DecodeName(byte[] name) => CcsidConverter.GetString(NameEncodingCcsid, name);

    // 61952 is the old IBM name for UTF-16: same bytes as 1200 for the characters a path uses.
    private int NameEncodingCcsid => NameCcsid is 61952 or 13488 ? 1200 : NameCcsid;

    /// <summary>Sends a request and reads its first reply.</summary>
    private async Task<byte[]> SendAsync(byte[] packet, ushort expectedReply, CancellationToken cancellationToken)
    {
        await SendPacketAsync(packet, cancellationToken).ConfigureAwait(false);
        return await ReceiveReplyAsync(expectedReply, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Reads the next reply of a chain.</summary>
    private Task<byte[]> ReceiveNextAsync(ushort expectedReply, CancellationToken cancellationToken)
        => ReceiveReplyAsync(expectedReply, cancellationToken);

    /// <summary>
    /// Reads and drops the rest of a reply chain, so the session stays usable after an
    /// error reply that was not the last one. If that fails the session is dropped.
    /// </summary>
    private async Task SkipRestOfChainAsync(byte[] reply, ushort expectedReply, CancellationToken cancellationToken)
    {
        try
        {
            while (!IfsExecutor.IsEndOfChain(reply))
                reply = await ReceiveNextAsync(expectedReply, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            Disconnect();
            throw;
        }
    }

    /// <summary>Sends a request answered by a single return code reply; returns the code.</summary>
    private async Task<int> SimpleAsync(byte[] packet, CancellationToken cancellationToken)
    {
        var reply = await SendAsync(packet, IfsExecutor.ReturnCodeReplyId, cancellationToken).ConfigureAwait(false);
        await SkipRestOfChainAsync(reply, IfsExecutor.ReturnCodeReplyId, cancellationToken).ConfigureAwait(false);
        return IfsExecutor.ParseReturnCode(reply);
    }

    private static void Check(int rc, string path, string operation)
    {
        if (rc != 0) throw IfsException.Create(rc, path, operation);
    }

    /// <summary>
    /// Lists attributes of the objects that match a path (which may end in a pattern).
    /// Returns null when the path or the directory does not exist. A positive
    /// <paramref name="maxCount"/> asks for at most that many entries, continuing after
    /// <paramref name="restart"/> (a restart ID, or a name when <paramref name="restartIsName"/>).
    /// </summary>
    public async Task<List<IfsRawEntry>?> ListAttributesAsync(string path, int maxCount, byte[]? restart, bool restartIsName, CancellationToken cancellationToken)
    {
        var packet = IfsExecutor.BuildListAttributes(EncodeName(path), NameCcsid, maxCount, restart, restartIsName,
            longFileSize: DatastreamLevel >= 16, NextCorrelation());
        var reply = await SendAsync(packet, IfsExecutor.ListAttributesReplyId, cancellationToken).ConfigureAwait(false);

        var entries = new List<IfsRawEntry>();
        int rc = 0;
        try
        {
            while (true)
            {
                if (IfsExecutor.GetReplyId(reply) == IfsExecutor.ListAttributesReplyId)
                    entries.Add(IfsExecutor.ParseListAttributes(reply, DatastreamLevel));
                else
                {
                    int code = IfsExecutor.ParseReturnCode(reply);
                    // 18 = no more files: the normal end of a listing.
                    if (code != 0 && code != 18 && rc == 0) rc = code;
                }
                if (IfsExecutor.IsEndOfChain(reply)) break;
                reply = await ReceiveNextAsync(IfsExecutor.ListAttributesReplyId, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            Disconnect();
            throw;
        }

        if (rc is 2 or 3) return null;
        Check(rc, path, "list");
        return entries;
    }

    /// <summary>Opens a file by name.</summary>
    public async Task<IfsOpenResult> OpenAsync(string path, int access, int sharing, int openOption, int dataCcsid, CancellationToken cancellationToken)
    {
        Db2Logger.Trace($"[{nameof(IfsConnectionManager)}] Open '{path}' access={access} sharing={sharing} option={openOption}.");
        var packet = IfsExecutor.BuildOpen(EncodeName(path), NameCcsid, dataCcsid, access, sharing, openOption, DatastreamLevel, NextCorrelation());
        var reply = await SendAsync(packet, IfsExecutor.OpenReplyId, cancellationToken).ConfigureAwait(false);
        await SkipRestOfChainAsync(reply, IfsExecutor.OpenReplyId, cancellationToken).ConfigureAwait(false);
        if (IfsExecutor.GetReplyId(reply) == IfsExecutor.ReturnCodeReplyId)
            throw IfsException.Create(IfsExecutor.ParseReturnCode(reply), path, "open");
        return IfsExecutor.ParseOpen(reply, DatastreamLevel);
    }

    /// <summary>
    /// Reads up to <paramref name="buffer"/>.Length bytes at <paramref name="offset"/>.
    /// Returns the number of bytes read; 0 means end of file.
    /// </summary>
    public async Task<int> ReadAsync(int handle, long offset, Memory<byte> buffer, string path, CancellationToken cancellationToken)
    {
        int want = Math.Min(buffer.Length, IfsExecutor.MaxBytesPerRead);
        if (want == 0) return 0;
        var reply = await SendAsync(IfsExecutor.BuildRead(handle, offset, want, DatastreamLevel, NextCorrelation()),
            IfsExecutor.ReadReplyId, cancellationToken).ConfigureAwait(false);

        int total = 0, rc = 0;
        try
        {
            while (true)
            {
                if (IfsExecutor.GetReplyId(reply) == IfsExecutor.ReadReplyId)
                {
                    var data = IfsExecutor.ParseRead(reply);
                    int n = Math.Min(data.Length, buffer.Length - total);
                    data.Span[..n].CopyTo(buffer.Span[total..]);
                    total += n;
                }
                else
                {
                    int code = IfsExecutor.ParseReturnCode(reply);
                    if (code != 0 && code != 22 && rc == 0) rc = code; // 22 = end of file
                }
                if (IfsExecutor.IsEndOfChain(reply)) break;
                reply = await ReceiveNextAsync(IfsExecutor.ReadReplyId, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            Disconnect();
            throw;
        }

        Check(rc, path, "read");
        return total;
    }

    /// <summary>Writes all of <paramref name="data"/> at <paramref name="offset"/>, in blocks the server accepts.</summary>
    public async Task WriteAsync(int handle, long offset, ReadOnlyMemory<byte> data, bool forceToStorage, string path, CancellationToken cancellationToken)
    {
        while (data.Length > 0)
        {
            int n = Math.Min(data.Length, MaxDataBlockSize);
            var packet = IfsExecutor.BuildWrite(handle, offset, data.Span[..n], forceToStorage, DatastreamLevel, NextCorrelation());
            // Like JTOpen, flag that more of the same write follows; each block is still answered.
            IfsExecutor.SetChainIndicator(packet, data.Length > n);
            var reply = await SendAsync(packet, IfsExecutor.WriteReplyId, cancellationToken).ConfigureAwait(false);
            await SkipRestOfChainAsync(reply, IfsExecutor.WriteReplyId, cancellationToken).ConfigureAwait(false);

            if (IfsExecutor.GetReplyId(reply) == IfsExecutor.ReturnCodeReplyId)
            {
                Check(IfsExecutor.ParseReturnCode(reply), path, "write");
            }
            else
            {
                var (rc, notWritten) = IfsExecutor.ParseWrite(reply);
                Check(rc, path, "write");
                if (notWritten != 0)
                    throw IfsException.Create(25, path, $"write ({n - notWritten} of {n} bytes written)");
            }
            offset += n;
            data = data[n..];
        }
    }

    /// <summary>Closes an open file.</summary>
    public async Task CloseAsync(int handle, string path, CancellationToken cancellationToken)
    {
        var reply = await SendAsync(IfsExecutor.BuildClose(handle, NextCorrelation()), IfsExecutor.CloseReplyId, cancellationToken).ConfigureAwait(false);
        await SkipRestOfChainAsync(reply, IfsExecutor.CloseReplyId, cancellationToken).ConfigureAwait(false);
        Check(IfsExecutor.ParseReturnCode(reply), path, "close");
    }

    /// <summary>Forces the data written to an open file to storage.</summary>
    public async Task CommitAsync(int handle, string path, CancellationToken cancellationToken)
        => Check(await SimpleAsync(IfsExecutor.BuildCommit(handle, NextCorrelation()), cancellationToken).ConfigureAwait(false), path, "flush");

    /// <summary>Sets the size of an open file (truncates or extends with zeros).</summary>
    public async Task SetSizeAsync(int handle, long size, string path, CancellationToken cancellationToken)
        => Check(await SimpleAsync(IfsExecutor.BuildSetSize(handle, size, DatastreamLevel, NextCorrelation()), cancellationToken).ConfigureAwait(false), path, "set length");

    /// <summary>Reads the owner name and data CCSID of an open file.</summary>
    public async Task<(string? Owner, int? Ccsid)> GetOwnerAndCcsidAsync(int handle, string path, CancellationToken cancellationToken)
    {
        var reply = await SendAsync(IfsExecutor.BuildListAttributesByHandle(handle, IfsExecutor.OwnerNameFlag, NextCorrelation()),
            IfsExecutor.ListAttributesReplyId, cancellationToken).ConfigureAwait(false);
        IfsRawEntry? entry = null;
        int rc = 0;
        try
        {
            while (true)
            {
                if (IfsExecutor.GetReplyId(reply) == IfsExecutor.ListAttributesReplyId)
                    entry ??= IfsExecutor.ParseListAttributes(reply, DatastreamLevel);
                else if (rc == 0)
                    rc = IfsExecutor.ParseReturnCode(reply);
                if (IfsExecutor.IsEndOfChain(reply)) break;
                reply = await ReceiveNextAsync(IfsExecutor.ListAttributesReplyId, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            Disconnect();
            throw;
        }
        if (rc is not (0 or 18)) Check(rc, path, "get attributes");
        string? owner = entry?.OwnerBytes is { } b ? CcsidConverter.GetString(SystemCcsid, b).Trim() : null;
        return (string.IsNullOrEmpty(owner) ? null : owner, entry?.DataCcsid);
    }

    public async Task CreateDirectoryAsync(string path, CancellationToken cancellationToken)
        => Check(await SimpleAsync(IfsExecutor.BuildCreateDirectory(EncodeName(path), NameCcsid, NextCorrelation()), cancellationToken).ConfigureAwait(false), path, "create directory");

    public async Task DeleteFileAsync(string path, CancellationToken cancellationToken)
        => Check(await SimpleAsync(IfsExecutor.BuildDeleteFile(EncodeName(path), NameCcsid, NextCorrelation()), cancellationToken).ConfigureAwait(false), path, "delete file");

    public async Task DeleteDirectoryAsync(string path, CancellationToken cancellationToken)
        => Check(await SimpleAsync(IfsExecutor.BuildDeleteDirectory(EncodeName(path), NameCcsid, NextCorrelation()), cancellationToken).ConfigureAwait(false), path, "delete directory");

    public async Task RenameAsync(string source, string target, bool replace, CancellationToken cancellationToken)
        => Check(await SimpleAsync(IfsExecutor.BuildRename(EncodeName(source), EncodeName(target), NameCcsid, replace, NextCorrelation()), cancellationToken).ConfigureAwait(false), source, "rename");
}
