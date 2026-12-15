using SharpSeries.Data;
using SharpSeries.HostServer;
using SharpSeries.Logging;
using SharpSeries.Pool;

namespace SharpSeries.Printing;

/// <summary>
/// A connection to the IBM i network print server (as-netprt, QNPSERVS) for working with
/// spooled files: list them, read their data, hold, release and delete them. Uses the
/// same connection string keys as <see cref="Db2Connection"/> (Server, User ID, Password,
/// Port, Pooling, Connection Timeout, TLS); physical sessions are pooled.
/// </summary>
/// <remarks>
/// A connection handles one request at a time. While a stream from
/// <see cref="OpenReadAsync"/> is open it holds the connection: dispose it first.
/// </remarks>
public sealed class SpooledFileConnection : IDisposable
{
    private readonly Db2ConnectionStringBuilder _builder = new();
    private NetworkPrintConnectionManager? _session;

    /// <summary>Creates a connection with no connection string.</summary>
    public SpooledFileConnection() { }

    /// <summary>Creates a connection, e.g. "Server=myhost;User ID=ME;Password=secret".</summary>
    public SpooledFileConnection(string connectionString) => ConnectionString = connectionString;

    /// <summary>The connection string.</summary>
    public string ConnectionString
    {
        get => _builder.ConnectionString;
        set => _builder.ConnectionString = value ?? string.Empty;
    }

    /// <summary>True while the connection holds a server session.</summary>
    public bool IsOpen => _session != null;

    /// <summary>The CCSID the server uses for text attributes.</summary>
    public int ServerCcsid => Session.ServerCcsid;

    internal NetworkPrintConnectionManager Session
        => _session ?? throw new InvalidOperationException("The SpooledFileConnection is not open. Call OpenAsync first.");

    /// <summary>Takes a session from the pool, or connects and signs on.</summary>
    public async Task OpenAsync(CancellationToken cancellationToken = default)
    {
        if (_session != null) return;
        var b = _builder;
        if (string.IsNullOrWhiteSpace(b.Server)) throw new InvalidOperationException("Connection string is missing 'Server'.");
        if (string.IsNullOrWhiteSpace(b.UserID)) throw new InvalidOperationException("Connection string is missing 'User ID'.");

        Db2Logger.Trace($"[{nameof(SpooledFileConnection)}] Opening network print connection to {b.Server}");
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (b.ConnectionTimeout > 0) timeout.CancelAfter(TimeSpan.FromSeconds(b.ConnectionTimeout));

        async Task<NetworkPrintConnectionManager> CreateAsync(CancellationToken ct)
        {
            var session = new NetworkPrintConnectionManager { Port = b.Port, Tls = b.TlsOptions };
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
                ? await HostServerConnectionPool<NetworkPrintConnectionManager>.GetConnectionAsync(PoolKey, CreateAsync, timeout.Token, b.PoolOptions).ConfigureAwait(false)
                : await CreateAsync(timeout.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"Connecting to {b.Server} did not complete within {b.ConnectionTimeout} seconds ('Connection Timeout').");
        }
    }

    // Attaches a session directly (unit tests).
    internal void Attach(NetworkPrintConnectionManager session) => _session = session;

    private string PoolKey => "netprt|" + _builder.ConnectionString;

    /// <summary>
    /// Lists spooled files. With no filter, the signed-on user's files are listed.
    /// </summary>
    public Task<List<SpooledFileInfo>> ListAsync(SpooledFileFilter? filter = null, CancellationToken cancellationToken = default)
        => Session.ListSpooledFilesAsync(filter, cancellationToken);

    /// <summary>
    /// Opens a spooled file's raw data (for *SCS files, EBCDIC text with SCS controls,
    /// which <see cref="SpooledFiles.ScsToLines"/> turns into text). The stream holds
    /// the connection until it is disposed.
    /// </summary>
    public async Task<Stream> OpenReadAsync(SpooledFileInfo file, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(file);
        var handle = await Session.OpenAsync(file, cancellationToken).ConfigureAwait(false);
        return new SpooledFileReadStream(Session, handle);
    }

    /// <summary>Reads a spooled file's raw data into memory.</summary>
    public async Task<byte[]> ReadAllBytesAsync(SpooledFileInfo file, CancellationToken cancellationToken = default)
    {
        await using var stream = (SpooledFileReadStream)await OpenReadAsync(file, cancellationToken).ConfigureAwait(false);
        using var ms = new MemoryStream();
        await stream.CopyToAsync(ms, cancellationToken).ConfigureAwait(false);
        return ms.ToArray();
    }

    /// <summary>
    /// Holds a spooled file. <paramref name="immediately"/> true (*IMMED) stops a file
    /// being printed at once; false (*PAGEEND) lets the current page finish.
    /// </summary>
    public Task HoldAsync(SpooledFileInfo file, bool immediately = true, CancellationToken cancellationToken = default)
        => Session.ControlAsync(file, NetworkPrintExecutor.ActionHold, "hold spooled file", cancellationToken, immediately ? "*IMMED" : "*PAGEEND");

    /// <summary>Releases a held spooled file.</summary>
    public Task ReleaseAsync(SpooledFileInfo file, CancellationToken cancellationToken = default)
        => Session.ControlAsync(file, NetworkPrintExecutor.ActionRelease, "release spooled file", cancellationToken);

    /// <summary>Deletes a spooled file.</summary>
    public Task DeleteAsync(SpooledFileInfo file, CancellationToken cancellationToken = default)
        => Session.ControlAsync(file, NetworkPrintExecutor.ActionDelete, "delete spooled file", cancellationToken);

    /// <summary>Returns the session to the pool (or disconnects it).</summary>
    public void Close()
    {
        var session = _session;
        if (session == null) return;
        _session = null;
        session.EndLease();
        if (_builder.Pooling)
            HostServerConnectionPool<NetworkPrintConnectionManager>.ReturnConnection(PoolKey, session);
        else
            session.Disconnect();
    }

    /// <summary>Closes the connection.</summary>
    public void Dispose() => Close();
}
