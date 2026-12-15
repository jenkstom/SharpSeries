using SharpSeries.Data;
using SharpSeries.HostServer;
using SharpSeries.Logging;
using SharpSeries.Pool;

namespace SharpSeries.Ifs;

/// <summary>
/// A connection to the IBM i File Host Server, which gives access to the integrated file
/// system (IFS). Uses the same connection string keys as <see cref="Db2Connection"/>
/// (Server, User ID, Password, Port, Encrypt, Pooling, Connection Timeout, CCSID).
/// Physical sessions are pooled and reused across connections with an identical
/// connection string.
/// </summary>
/// <remarks>
/// A connection carries one request at a time: use one connection per thread. Several
/// files may be open on it at once, but their operations must not overlap. Use
/// <see cref="IfsFileSystem"/> for the file operations.
/// </remarks>
public sealed class IfsConnection : IDisposable, IAsyncDisposable
{
    private readonly Db2ConnectionStringBuilder _connectionStringBuilder = new();
    private IfsConnectionManager? _session;

    // Files opened through this connection and not yet closed: a session that still has
    // open handles on the server is not given back to the pool.
    private int _openFiles;

    internal void FileOpened() => Interlocked.Increment(ref _openFiles);
    internal void FileClosed() => Interlocked.Decrement(ref _openFiles);

    /// <summary>Creates a connection without a connection string.</summary>
    public IfsConnection()
    {
    }

    /// <summary>Creates a connection with the given connection string.</summary>
    /// <param name="connectionString">e.g. "Server=myhost;User ID=MYUSER;Password=secret".</param>
    public IfsConnection(string connectionString)
    {
        ConnectionString = connectionString;
    }

    /// <summary>
    /// Wraps a session that is already connected (tests attach one to a fake server).
    /// The connection is not pooled: closing it disconnects the session.
    /// </summary>
    internal IfsConnection(IfsConnectionManager session)
    {
        _connectionStringBuilder.ConnectionString = "Pooling=false";
        _session = session;
    }

    /// <summary>The connection string used to open the file server session.</summary>
    public string ConnectionString
    {
        get => _connectionStringBuilder.ConnectionString;
        set
        {
            if (_session != null) throw new InvalidOperationException("The connection string cannot be changed while the connection is open.");
            _connectionStringBuilder.ConnectionString = value ?? string.Empty;
        }
    }

    /// <summary>The job CCSID from the connection string (default 37), used for owner names.</summary>
    public int Ccsid => _connectionStringBuilder.Ccsid;

    /// <summary>Whether the connection holds an open server session.</summary>
    public bool IsOpen => _session != null;

    /// <summary>The datastream level the server agreed to (16 or more on V6R1 and later).</summary>
    public int DatastreamLevel => Session.DatastreamLevel;

    internal IfsConnectionManager? CurrentSession => _session;

    internal IfsConnectionManager Session
        => _session ?? throw new InvalidOperationException("The IfsConnection is not open. Call Open or OpenAsync first.");

    /// <summary>Opens the connection (see <see cref="OpenAsync"/>).</summary>
    public void Open() => OpenAsync().GetAwaiter().GetResult();

    /// <summary>
    /// Opens the connection: takes an established session from the pool, or connects,
    /// signs on and exchanges attributes with a new file server job.
    /// </summary>
    /// <exception cref="TimeoutException">The connection did not complete within Connection Timeout.</exception>
    public async Task OpenAsync(CancellationToken cancellationToken = default)
    {
        if (_session != null)
            return;

        var b = _connectionStringBuilder;
        if (string.IsNullOrWhiteSpace(b.Server))
            throw new InvalidOperationException("Connection string is missing 'Server'.");
        if (string.IsNullOrWhiteSpace(b.UserID))
            throw new InvalidOperationException("Connection string is missing 'User ID'.");

        Db2Logger.Trace($"[{nameof(IfsConnection)}] Opening file server connection to {b.Server}");

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (b.ConnectionTimeout > 0)
            timeout.CancelAfter(TimeSpan.FromSeconds(b.ConnectionTimeout));

        async Task<IfsConnectionManager> CreateAsync(CancellationToken ct)
        {
            var session = new IfsConnectionManager { Port = b.Port, Tls = b.TlsOptions, SystemCcsid = b.Ccsid };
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
                ? await HostServerConnectionPool<IfsConnectionManager>.GetConnectionAsync(PoolKey, CreateAsync, timeout.Token, b.PoolOptions).ConfigureAwait(false)
                : await CreateAsync(timeout.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"Connecting to {b.Server} did not complete within {b.ConnectionTimeout} seconds ('Connection Timeout').");
        }
    }

    private string PoolKey => "ifs|" + _connectionStringBuilder.ConnectionString;

    /// <summary>
    /// Closes the connection. A healthy session goes back to the pool; one left unusable
    /// (for example by cancelling a request mid-reply) is disconnected. Files still open
    /// on the connection are closed by the server when the session ends (such a session is
    /// not pooled).
    /// </summary>
    public void Close()
    {
        var session = _session;
        if (session == null) return;
        _session = null;

        session.EndLease();
        bool filesOpen = Interlocked.Exchange(ref _openFiles, 0) != 0;
        if (!_connectionStringBuilder.Pooling)
            session.Disconnect();
        else if (filesOpen)
            HostServerConnectionPool<IfsConnectionManager>.DiscardConnection(PoolKey, session);
        else
            HostServerConnectionPool<IfsConnectionManager>.ReturnConnection(PoolKey, session);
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
