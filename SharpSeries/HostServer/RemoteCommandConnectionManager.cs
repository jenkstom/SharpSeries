// This file is a derivative work of JTOpen (RemoteCommandImplRemote.java).
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 1997-2024 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.
// This file has been modified from the original.

using SharpSeries.Commands;
using SharpSeries.Encoding;
using SharpSeries.Logging;

namespace SharpSeries.HostServer;

/// <summary>
/// Manages the conversation with the IBM i remote command host server (QZRCSRVS,
/// service "as-rmtcmd"): sign-on from <see cref="HostServerSessionBase"/>, then the
/// exchange attributes handshake, then run command and call program requests.
/// </summary>
internal class RemoteCommandConnectionManager : HostServerSessionBase
{
    protected override ushort ServerId => RemoteCommandExecutor.RemoteCommandServerId;
    protected override string ServiceName => "as-rmtcmd";

    // as-rmtcmd listens on 8475 (9475 with TLS). Used only when the Server Mapper cannot be reached.
    protected override int FallbackPort => 8475;

    // A failed program call may be answered with the failure reply ID.
    protected override ushort? AlternateReplyId => RemoteCommandExecutor.CallProgramFailureReplyId;

    /// <summary>CCSID sent in the exchange attributes request (the client's CCSID). Set before connecting.</summary>
    public int ClientCcsid { get; set; } = 37;

    /// <summary>National language version for server messages, four digits (2924 = English). Set before connecting.</summary>
    public string Nlv { get; set; } = "2924";

    /// <summary>CCSID of the server job, from the exchange attributes reply; used for names and API text.</summary>
    public int JobCcsid { get; private set; } = 37;

    /// <summary>The server's data stream level, from the exchange attributes reply.</summary>
    public int DataStreamLevel { get; private set; }

    /// <summary>Connects, signs on and exchanges attributes with the new server job.</summary>
    public override async Task ConnectAndAuthenticateAsync(string host, string user, string password, CancellationToken cancellationToken = default)
    {
        await base.ConnectAndAuthenticateAsync(host, user, password, cancellationToken).ConfigureAwait(false);
        await ExchangeAttributesAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Sends the exchange attributes request and records the server job's CCSID and data
    /// stream level (JTOpen RemoteCommandImplRemote.openOffThread()).
    /// </summary>
    public async Task ExchangeAttributesAsync(CancellationToken cancellationToken = default)
    {
        await SendPacketAsync(RemoteCommandExecutor.BuildExchangeAttributes(ClientCcsid, Nlv), cancellationToken).ConfigureAwait(false);
        var reply = await ReceiveReplyWithBodyAsync(RemoteCommandExecutor.ExchangeAttributesReplyId, cancellationToken).ConfigureAwait(false)
            ?? throw new IOException("The remote command server closed the connection during the exchange attributes handshake.");

        var parsed = RemoteCommandExecutor.ParseExchangeAttributesReply(reply);
        CheckReturnCode(parsed.ReturnCode, "exchange attributes");
        JobCcsid = UsableCcsid(parsed.Ccsid) ? parsed.Ccsid : ClientCcsid;
        DataStreamLevel = parsed.DataStreamLevel;
        Db2Logger.Debug($"[{nameof(RemoteCommandConnectionManager)}] Server job CCSID {parsed.Ccsid} (using {JobCcsid}), data stream level {DataStreamLevel}.");
    }

    // A CCSID the converter can use for text; 65535 (binary) and unknown ones fall back.
    private static bool UsableCcsid(int ccsid)
    {
        if (ccsid <= 0 || ccsid == 65535) return false;
        try { CcsidConverter.GetEncoding(ccsid); return true; }
        catch (NotSupportedException) { return false; }
    }

    /// <summary>Runs a CL command; returns the server return code and messages.</summary>
    public async Task<CommandResult> RunCommandAsync(string command, MessageOption option, CancellationToken cancellationToken = default)
    {
        Db2Logger.Trace($"[{nameof(RemoteCommandConnectionManager)}] Running command{(Db2Logger.IncludeSensitiveData ? ": " + command : ".")}");
        byte[] packet = RemoteCommandExecutor.BuildRunCommand(command, DataStreamLevel, option, JobCcsid);
        await SendPacketAsync(packet, cancellationToken).ConfigureAwait(false);
        var reply = await ReceiveReplyWithBodyAsync(RemoteCommandExecutor.RunCommandReplyId, cancellationToken).ConfigureAwait(false)
            ?? throw new IOException("The remote command server closed the connection during a run command request.");
        int replyId = System.Buffers.Binary.BinaryPrimitives.ReadUInt16BigEndian(reply.AsSpan(18, 2));
        if (replyId != RemoteCommandExecutor.RunCommandReplyId)
        {
            Disconnect();
            throw new InvalidDataException($"Expected reply 0x{RemoteCommandExecutor.RunCommandReplyId:X4} but received 0x{replyId:X4}.");
        }

        int rc = RemoteCommandExecutor.GetReturnCode(reply);
        var messages = RemoteCommandExecutor.ParseMessages(reply, JobCcsid);
        CheckReturnCode(rc, "run command", messages);
        return new CommandResult(rc != RemoteCommandExecutor.RcCommandFailed, rc, messages);
    }

    /// <summary>Calls a program; returns success, messages and each parameter's output.</summary>
    public async Task<ProgramCallResult> CallProgramAsync(string library, string program, IReadOnlyList<ProgramParameter> parameters, MessageOption option, CancellationToken cancellationToken = default)
    {
        Db2Logger.Trace($"[{nameof(RemoteCommandConnectionManager)}] Calling program {library}/{program} with {parameters.Count} parameter(s).");
        byte[] packet = RemoteCommandExecutor.BuildCallProgram(library, program, parameters, DataStreamLevel, option, JobCcsid);
        await SendPacketAsync(packet, cancellationToken).ConfigureAwait(false);
        var reply = await ReceiveReplyWithBodyAsync(RemoteCommandExecutor.CallProgramReplyId, cancellationToken).ConfigureAwait(false)
            ?? throw new IOException("The remote command server closed the connection during a call program request.");

        int rc = RemoteCommandExecutor.GetReturnCode(reply);
        if (rc is not (RemoteCommandExecutor.RcProgramNotResolved or RemoteCommandExecutor.RcProgramFailed))
            CheckReturnCode(rc, "call program");
        if (IsSuccess(rc))
            return new ProgramCallResult(true, rc, Array.Empty<HostMessage>(), RemoteCommandExecutor.ParseCallProgramOutput(reply, parameters));

        var messages = RemoteCommandExecutor.ParseMessages(reply, JobCcsid);
        return new ProgramCallResult(false, rc, messages, new byte[]?[parameters.Count]);
    }

    // 0 and the warnings JTOpen treats as success (limited user, CCSID/NLV fallbacks).
    private static bool IsSuccess(int rc) => rc is 0x0000 or 0x0100 or (>= 0x0104 and <= 0x0108);

    /// <summary>
    /// Throws for a return code that is neither success, a warning, nor a command or call
    /// failure (which come back as a result with messages). Codes after which JTOpen
    /// drops the connection also mark this session broken.
    /// </summary>
    private void CheckReturnCode(int rc, string operation, IReadOnlyList<HostMessage>? messages = null)
    {
        if (rc is RemoteCommandExecutor.RcCommandFailed or RemoteCommandExecutor.RcProgramNotResolved or RemoteCommandExecutor.RcProgramFailed)
            return;
        if (IsSuccess(rc))
        {
            if (rc != 0) Db2Logger.Debug($"[{nameof(RemoteCommandConnectionManager)}] {operation}: warning return code 0x{rc:X4}.");
            return;
        }

        string description = CommandException.DescribeError(rc) ?? "The remote command server returned an unknown return code.";
        if (rc is not (0x0303 or 0x0401))
        {
            Db2Logger.Error($"[{nameof(RemoteCommandConnectionManager)}] {operation}: return code 0x{rc:X4}; dropping the session.");
            Disconnect();
        }
        throw new CommandException($"{description} (operation: {operation}, server return code: 0x{rc:X4})", rc, messages);
    }
}
