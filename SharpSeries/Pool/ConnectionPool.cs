using SharpSeries.HostServer;
using SharpSeries.Logging;

namespace SharpSeries.Pool;

/// <summary>
/// A thread-safe, static connection pooling manager for SQL database sessions.
/// Because establishing a new physical TCP connection and completing the host server sign-on
/// handshake with an IBM i Host Server is expensive mathematically and chronologically,
/// this pool retains physical connections even after the ADO.NET <see cref="Data.Db2Connection"/> is closed.
/// Future database requests using the identical connection string will reuse an idle connection from this pool.
/// Delegates to the generic <see cref="HostServerConnectionPool{TSession}"/>.
/// </summary>
public static class ConnectionPool
{
    /// <summary>
    /// Retrieves a pooled physical database connection or establishes a new one if the pool queue is empty.
    /// </summary>
    /// <param name="connectionString">The full connection string. Used as the unique pooling cache key.</param>
    /// <param name="host">The Host name or IP address of the IBM i system.</param>
    /// <param name="port">The database host server port, or 0 to ask the Server Mapper.</param>
    /// <param name="user">The user profile.</param>
    /// <param name="password">The password.</param>
    /// <param name="cancellationToken">A token to abort connection attempts if taking too long.</param>
    /// <param name="options">Pool sizing and lifetime settings; null for the defaults.</param>
    /// <param name="connectOptions">TLS, timeout and other settings for a new connection; null for the defaults.</param>
    /// <returns>A connected and authenticated <see cref="HostServerConnectionManager"/> ready for SQL requests.</returns>
    internal static async Task<HostServerConnectionManager> GetConnectionAsync(
        string connectionString, string host, int port, string user, string password, CancellationToken cancellationToken,
        PoolOptions? options = null, ConnectOptions? connectOptions = null)
    {
        Db2Logger.Trace($"[{nameof(ConnectionPool)}] Requesting connection to {host}");

        return await HostServerConnectionPool<HostServerConnectionManager>.GetConnectionAsync(
            connectionString,
            ct => CreateAsync(host, port, user, password, ct, connectOptions),
            cancellationToken,
            options).ConfigureAwait(false);
    }

    /// <summary>
    /// Signs on a new, unpooled session. If sign-on fails the socket is closed.
    /// </summary>
    internal static async Task<HostServerConnectionManager> CreateAsync(string host, int port, string user, string password, CancellationToken cancellationToken,
        ConnectOptions? connectOptions = null)
    {
        var options = connectOptions ?? ConnectOptions.Default;
        var newConnection = new HostServerConnectionManager { Options = options, Tls = options.Tls, AdditionalAuthenticationFactor = options.AdditionalAuthenticationFactor, KeepAliveSeconds = options.KeepAliveSeconds };
        try
        {
            await newConnection.ConnectAndAuthenticateAsync(host, port, user, password, cancellationToken).ConfigureAwait(false);
            return newConnection;
        }
        catch
        {
            newConnection.Disconnect();
            throw;
        }
    }

    /// <summary>
    /// Relinquishes a physical connection back to the thread-safe connection pool queue for later reuse.
    /// This happens automatically when an ADO.NET Db2Connection is Closed or Disposed.
    /// </summary>
    internal static void ReturnConnection(string connectionString, HostServerConnectionManager connection)
        => HostServerConnectionPool<HostServerConnectionManager>.ReturnConnection(connectionString, connection);

    /// <summary>
    /// Disconnects a session that must not be reused and frees its place in the pool.
    /// </summary>
    internal static void DiscardConnection(string connectionString, HostServerConnectionManager connection)
        => HostServerConnectionPool<HostServerConnectionManager>.DiscardConnection(connectionString, connection);

    /// <summary>
    /// Forcefully empties all pooled connection queues and severs their underlying TCP/IP sockets.
    /// Useful during application shutdown or when flushing stale/broken connection states.
    /// </summary>
    public static void ClearAllPools()
        => HostServerConnectionPool<HostServerConnectionManager>.ClearAllPools();

    /// <summary>
    /// Disconnects the idle sessions of one connection string's pool; sessions in use are
    /// disconnected when they are returned instead of being pooled again.
    /// </summary>
    public static void ClearPool(string connectionString)
        => HostServerConnectionPool<HostServerConnectionManager>.ClearPool(connectionString);
}
