// Parts of this file are a derivative work of JTOpen (RemoteCommandImplRemote.runServiceProgram).
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 1997-2024 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.
// This file has been modified from the original.

using SharpSeries.Data;
using SharpSeries.Encoding;
using SharpSeries.HostServer;
using SharpSeries.Logging;
using SharpSeries.Pool;

namespace SharpSeries.Commands;

/// <summary>
/// A connection to the IBM i remote command host server (QZRCSRVS): runs CL commands and
/// calls programs and service program procedures in a server job signed on as the
/// connection's user. Uses the same connection string keys as <see cref="Db2Connection"/>
/// (Server, User ID, Password, CCSID, Encrypt, Pooling, ...). Sessions are pooled
/// and reused across connections with an identical connection string and NLV.
/// </summary>
/// <remarks>
/// A connection runs one request at a time: concurrent calls on the same connection wait
/// their turn. Use separate connections for parallel work. The server job persists
/// for the life of the pooled session, so its library list and other job state carry
/// over from one request to the next and to the next user of the session.
/// </remarks>
public sealed class CommandConnection : IDisposable, IAsyncDisposable
{
    /// <summary>The most user parameters QZRUCLSP passes to a service program procedure.</summary>
    public const int MaxServiceProgramParameters = 7;

    private readonly Db2ConnectionStringBuilder _connectionStringBuilder = new();
    private readonly SemaphoreSlim _gate = new(1, 1);
    private RemoteCommandConnectionManager? _session;
    private string _nlv = "2924";

    /// <summary>Creates an unopened connection; set <see cref="ConnectionString"/> before opening.</summary>
    public CommandConnection()
    {
    }

    /// <summary>Creates an unopened connection with a connection string, e.g. "Server=myhost;User ID=MYUSER;Password=secret".</summary>
    public CommandConnection(string connectionString)
    {
        ConnectionString = connectionString;
    }

    /// <summary>The connection string used to open the session.</summary>
    public string ConnectionString
    {
        get => _connectionStringBuilder.ConnectionString;
        set
        {
            ThrowIfOpen();
            _connectionStringBuilder.ConnectionString = value ?? string.Empty;
        }
    }

    /// <summary>The client CCSID sent to the server (from the connection string; 37 by default).</summary>
    public int Ccsid => _connectionStringBuilder.Ccsid;

    /// <summary>
    /// The national language version of server messages, four digits: 2924 (English, the
    /// default), 2928 (French), 2929 (German), ... Set before opening.
    /// </summary>
    public string Nlv
    {
        get => _nlv;
        set
        {
            ThrowIfOpen();
            if (value == null || value.Length != 4 || !value.All(char.IsAsciiDigit))
                throw new ArgumentException("The NLV must be four digits, e.g. 2924.", nameof(value));
            _nlv = value;
        }
    }

    /// <summary>Which messages commands and calls return (<see cref="Commands.MessageOption.All"/> by default).</summary>
    public MessageOption MessageOption { get; set; } = MessageOption.All;

    /// <summary>
    /// When true, a command or program that fails throws <see cref="CommandException"/>
    /// instead of returning a result with <see cref="CommandResult.Success"/> false.
    /// </summary>
    public bool ThrowOnFailure { get; set; }

    /// <summary>Whether the connection holds an open server session.</summary>
    public bool IsOpen => _session != null;

    /// <summary>CCSID of the server job, used for object names and for the text of the system APIs.</summary>
    public int JobCcsid => Session.JobCcsid;

    /// <summary>The server's data stream level (10 or more: messages carry help text; 11 or more: message keys).</summary>
    public int DataStreamLevel => Session.DataStreamLevel;

    /// <summary>The user profile the connection signs on as, from the connection string.</summary>
    internal string UserName => _connectionStringBuilder.UserID;

    internal RemoteCommandConnectionManager Session
        => _session ?? throw new InvalidOperationException("The CommandConnection is not open. Call OpenAsync first.");

    private string PoolKey => "rmtcmd|" + _nlv + "|" + _connectionStringBuilder.ConnectionString;

    /// <summary>
    /// Opens the connection: takes a session from the pool, or connects, signs on and
    /// exchanges attributes with a new server job.
    /// </summary>
    public async Task OpenAsync(CancellationToken cancellationToken = default)
    {
        if (_session != null) return;

        var b = _connectionStringBuilder;
        if (string.IsNullOrWhiteSpace(b.Server)) throw new InvalidOperationException("Connection string is missing 'Server'.");
        if (string.IsNullOrWhiteSpace(b.UserID)) throw new InvalidOperationException("Connection string is missing 'User ID'.");

        Db2Logger.Trace($"[{nameof(CommandConnection)}] Opening remote command connection to {b.Server}");
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (b.ConnectionTimeout > 0) timeout.CancelAfter(TimeSpan.FromSeconds(b.ConnectionTimeout));

        string nlv = _nlv;
        async Task<RemoteCommandConnectionManager> CreateAsync(CancellationToken ct)
        {
            var session = new RemoteCommandConnectionManager { Port = b.Port, Tls = b.TlsOptions, ClientCcsid = b.Ccsid, Nlv = nlv };
            try
            {
                await session.ConnectAndAuthenticateAsync(b.Server, b.UserID, b.Password, ct).ConfigureAwait(false);
                return session;
            }
            catch
            {
                session.Disconnect();
                throw;
            }
        }

        try
        {
            _session = b.Pooling
                ? await HostServerConnectionPool<RemoteCommandConnectionManager>.GetConnectionAsync(PoolKey, CreateAsync, timeout.Token, b.PoolOptions).ConfigureAwait(false)
                : await CreateAsync(timeout.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"Connecting to {b.Server} did not complete within {b.ConnectionTimeout} seconds ('Connection Timeout').");
        }
    }

    /// <summary>Opens the connection (see <see cref="OpenAsync"/>).</summary>
    public void Open() => OpenAsync().GetAwaiter().GetResult();

    /// <summary>
    /// Runs a CL command, e.g. "CRTDTAARA DTAARA(MYLIB/MYAREA) TYPE(*CHAR) LEN(10)".
    /// Returns whether it succeeded and the messages it sent; throws
    /// <see cref="CommandException"/> on failure when <see cref="ThrowOnFailure"/> is set.
    /// </summary>
    /// <remarks>Opens the connection first if needed.</remarks>
    public async Task<CommandResult> RunCommandAsync(string command, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(command);
        var result = await RunExclusiveAsync(s => s.RunCommandAsync(command, MessageOption, cancellationToken), cancellationToken).ConfigureAwait(false);
        if (ThrowOnFailure) result.ThrowIfFailed("The command");
        return result;
    }

    /// <summary>Runs a CL command (see <see cref="RunCommandAsync"/>).</summary>
    public CommandResult RunCommand(string command) => RunCommandAsync(command).GetAwaiter().GetResult();

    /// <summary>
    /// Calls a program with the given parameters, e.g. ("QSYS", "QWCRSVAL", ...). Returns
    /// whether it succeeded, its messages, and the output of each output and input/output
    /// parameter. A program or library that does not exist fails with message MCH3401.
    /// </summary>
    public async Task<ProgramCallResult> CallProgramAsync(string library, string program, IReadOnlyList<ProgramParameter> parameters, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(library);
        ArgumentException.ThrowIfNullOrWhiteSpace(program);
        ArgumentNullException.ThrowIfNull(parameters);
        var result = await RunExclusiveAsync(s => s.CallProgramAsync(library, program, parameters, MessageOption, cancellationToken), cancellationToken).ConfigureAwait(false);
        if (ThrowOnFailure) result.ThrowIfFailed($"The call to {library.Trim().ToUpperInvariant()}/{program.Trim().ToUpperInvariant()}");
        return result;
    }

    /// <summary>Calls a program (see <see cref="CallProgramAsync"/>).</summary>
    public ProgramCallResult CallProgram(string library, string program, IReadOnlyList<ProgramParameter> parameters)
        => CallProgramAsync(library, program, parameters).GetAwaiter().GetResult();

    /// <summary>
    /// Calls an exported procedure of a service program through the QZRUCLSP API, with
    /// up to 7 parameters, each passed by reference or by value
    /// (<see cref="ProgramParameter.Passing"/>). By-value parameters must be 4-byte integers.
    /// </summary>
    /// <param name="library">The service program's library.</param>
    /// <param name="serviceProgram">The service program name.</param>
    /// <param name="procedure">The exported procedure name; case matters.</param>
    /// <param name="parameters">The procedure's parameters.</param>
    /// <param name="returnFormat">Whether the procedure returns a 4-byte integer.</param>
    /// <param name="cancellationToken">Cancels the wait (the session is then dropped).</param>
    public async Task<ServiceProgramCallResult> CallServiceProgramAsync(string library, string serviceProgram, string procedure, IReadOnlyList<ProgramParameter> parameters,
        ServiceProgramReturnFormat returnFormat = ServiceProgramReturnFormat.None, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(library);
        ArgumentException.ThrowIfNullOrWhiteSpace(serviceProgram);
        ArgumentException.ThrowIfNullOrWhiteSpace(procedure);
        ArgumentNullException.ThrowIfNull(parameters);
        if (parameters.Count > MaxServiceProgramParameters)
            throw new ArgumentException($"QZRUCLSP passes at most {MaxServiceProgramParameters} parameters to a procedure.", nameof(parameters));
        if (returnFormat is not (ServiceProgramReturnFormat.None or ServiceProgramReturnFormat.Integer))
            throw new ArgumentOutOfRangeException(nameof(returnFormat));

        var call = await RunExclusiveAsync(async s =>
        {
            var list = BuildServiceProgramParameters(library, serviceProgram, procedure, parameters, returnFormat, s.DataStreamLevel, s.JobCcsid);
            return await s.CallProgramAsync("QSYS", "QZRUCLSP", list, MessageOption, cancellationToken).ConfigureAwait(false);
        }, cancellationToken).ConfigureAwait(false);

        var output = new byte[]?[parameters.Count];
        int? returnValue = null, errno = null;
        if (call.Success)
        {
            for (int i = 0; i < parameters.Count; i++) output[i] = call.OutputData[7 + i];
            if (returnFormat == ServiceProgramReturnFormat.Integer)
            {
                byte[] value = call.OutputData[6]!;
                returnValue = HostData.ReadInt32(value, 0);
                errno = HostData.ReadInt32(value, 4);
            }
        }
        var result = new ServiceProgramCallResult(call, output, returnValue, errno);
        if (ThrowOnFailure) result.ThrowIfFailed($"The call to {serviceProgram.Trim().ToUpperInvariant()} procedure {procedure}");
        return result;
    }

    /// <summary>Calls a service program procedure (see <see cref="CallServiceProgramAsync"/>).</summary>
    public ServiceProgramCallResult CallServiceProgram(string library, string serviceProgram, string procedure, IReadOnlyList<ProgramParameter> parameters,
        ServiceProgramReturnFormat returnFormat = ServiceProgramReturnFormat.None)
        => CallServiceProgramAsync(library, serviceProgram, procedure, parameters, returnFormat).GetAwaiter().GetResult();

    /// <summary>
    /// The QZRUCLSP parameter list: service program, procedure name (CCSID 37, NUL
    /// terminated), return value format (3 = integer and errno), parameter formats,
    /// parameter count, error code, return value, then the procedure's parameters.
    /// </summary>
    internal static List<ProgramParameter> BuildServiceProgramParameters(string library, string serviceProgram, string procedure,
        IReadOnlyList<ProgramParameter> parameters, ServiceProgramReturnFormat returnFormat, int dataStreamLevel, int jobCcsid)
    {
        byte[] name = new byte[20];
        RemoteCommandExecutor.WriteName(name.AsSpan(0, 10), serviceProgram, jobCcsid);
        RemoteCommandExecutor.WriteName(name.AsSpan(10, 10), library, jobCcsid);

        byte[] procedureName = [.. CcsidConverter.GetBytes(37, procedure), 0];

        byte[] formats = new byte[parameters.Count * 4];
        for (int i = 0; i < parameters.Count; i++)
        {
            var p = parameters[i] ?? throw new ArgumentException($"Parameter {i} is null.", nameof(parameters));
            int format = dataStreamLevel < 6 && p.IsNull ? (int)ParameterPassing.ByValue : (int)p.Passing;
            HostData.Int32(format).CopyTo(formats, i * 4);
        }

        var list = new List<ProgramParameter>(7 + parameters.Count)
        {
            ProgramParameter.Input(name),
            ProgramParameter.Input(procedureName),
            ProgramParameter.Input(HostData.Int32(returnFormat == ServiceProgramReturnFormat.Integer ? 3 : 0)),
            ProgramParameter.Input(formats),
            ProgramParameter.Input(HostData.Int32(parameters.Count)),
            ProgramParameter.Output(8), // error code: bytes provided 0, so errors come back as escape messages
            ProgramParameter.Output(returnFormat == ServiceProgramReturnFormat.Integer ? 8 : 4),
        };
        list.AddRange(parameters);
        return list;
    }

    // Runs one request at a time on this connection, opening it first if needed.
    private async Task<T> RunExclusiveAsync<T>(Func<RemoteCommandConnectionManager, Task<T>> operation, CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_session == null) await OpenAsync(cancellationToken).ConfigureAwait(false);
            return await operation(_session!).ConfigureAwait(false);
        }
        finally
        {
            _gate.Release();
        }
    }

    private void ThrowIfOpen()
    {
        if (_session != null) throw new InvalidOperationException("Close the connection before changing its settings.");
    }

    /// <summary>
    /// Closes the connection. A healthy session goes back to the pool; one left unusable
    /// (a cancelled request, a protocol error) is disconnected.
    /// </summary>
    public void Close()
    {
        var session = _session;
        if (session == null) return;
        _session = null;

        session.EndLease();
        if (_connectionStringBuilder.Pooling)
            HostServerConnectionPool<RemoteCommandConnectionManager>.ReturnConnection(PoolKey, session);
        else
            session.Disconnect();
    }

    /// <summary>Closes the connection (see <see cref="Close"/>).</summary>
    public void Dispose() => Close();

    /// <summary>Closes the connection (see <see cref="Close"/>).</summary>
    public ValueTask DisposeAsync()
    {
        Close();
        return ValueTask.CompletedTask;
    }
}
