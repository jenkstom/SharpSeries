using System.Collections.Concurrent;
using SharpSeries.HostServer;
using SharpSeries.Logging;

namespace SharpSeries.Pool;

/// <summary>Limits applied to one pool (one connection string).</summary>
/// <param name="MaxPoolSize">Most sessions open at once for the key, in use or idle.</param>
/// <param name="AcquireTimeout">How long to wait for a free slot when the pool is full.</param>
/// <param name="IdleTimeout">Idle sessions older than this are closed instead of reused.</param>
public sealed record PoolOptions(int MaxPoolSize, TimeSpan AcquireTimeout, TimeSpan IdleTimeout)
{
    /// <summary>100 sessions, 30 seconds to acquire one, closed after 5 idle minutes.</summary>
    public static PoolOptions Default { get; } = new(100, TimeSpan.FromSeconds(30), TimeSpan.FromMinutes(5));
}

/// <summary>
/// A thread-safe, static connection pool generic over the host-server session type
/// (SQL database, data queue, ...). Signing on to a host server is expensive, so
/// sessions are kept after their owner closes and reused by later owners with the same
/// pool key.
/// </summary>
/// <remarks>
/// A session is handed to one owner at a time. Before reuse it must be healthy:
/// connected, not marked broken by a failed or cancelled exchange, and with no reply
/// outstanding. Anything else is disconnected instead of pooled. Each key allows at
/// most <see cref="PoolOptions.MaxPoolSize"/> sessions; callers wait for a free one up
/// to <see cref="PoolOptions.AcquireTimeout"/>.
/// </remarks>
public static class HostServerConnectionPool<TSession> where TSession : HostServerSessionBase
{
    private sealed class Pool
    {
        public Pool(int maxSize) => Slots = new SemaphoreSlim(maxSize, maxSize);

        public readonly ConcurrentStack<(TSession Session, DateTime IdleSince)> Idle = new();

        // Sessions handed out by this pool, each holding one slot until returned.
        public readonly ConcurrentDictionary<TSession, byte> Leased = new(ReferenceEqualityComparer.Instance);

        public readonly SemaphoreSlim Slots;
    }

    // Pool keys contain passwords: they are never logged.
    private static readonly ConcurrentDictionary<string, Pool> _pools = new();

    private static Pool PoolFor(string poolKey, PoolOptions options)
        => _pools.GetOrAdd(poolKey, _ => new Pool(Math.Max(1, options.MaxPoolSize)));

    /// <summary>
    /// Retrieves a healthy pooled session, or creates one with <paramref name="factory"/>.
    /// </summary>
    /// <param name="poolKey">The unique pooling key (typically the connection string).</param>
    /// <param name="factory">Creates and connects a brand new session on demand.</param>
    /// <param name="cancellationToken">A token to abort the wait or the connection attempt.</param>
    /// <param name="options">Pool limits; <see cref="PoolOptions.Default"/> when null.</param>
    /// <exception cref="TimeoutException">The pool stayed full for the whole acquire timeout.</exception>
    public static async Task<TSession> GetConnectionAsync(
        string poolKey, Func<CancellationToken, Task<TSession>> factory, CancellationToken cancellationToken, PoolOptions? options = null)
    {
        options ??= PoolOptions.Default;
        var pool = PoolFor(poolKey, options);

        if (!await pool.Slots.WaitAsync(options.AcquireTimeout, cancellationToken).ConfigureAwait(false))
            throw new TimeoutException(
                $"No connection became free within {options.AcquireTimeout.TotalSeconds:0} seconds: all {options.MaxPoolSize} pooled connections are in use. " +
                "Close connections promptly (a using block), or raise 'Max Pool Size'.");

        try
        {
            while (pool.Idle.TryPop(out var idle))
            {
                if (DateTime.UtcNow - idle.IdleSince > options.IdleTimeout || !idle.Session.CanBeReused)
                {
                    Db2Logger.Debug($"[{nameof(HostServerConnectionPool<TSession>)}] Discarding a stale or broken pooled session.");
                    idle.Session.Disconnect();
                    continue;
                }

                pool.Leased[idle.Session] = 0;
                Db2Logger.Debug($"[{nameof(HostServerConnectionPool<TSession>)}] Session retrieved from pool. Idle sessions left: {pool.Idle.Count}");
                return idle.Session;
            }

            Db2Logger.Info($"[{nameof(HostServerConnectionPool<TSession>)}] No idle session. Creating a new physical session.");
            var session = await factory(cancellationToken).ConfigureAwait(false);
            pool.Leased[session] = 0;
            return session;
        }
        catch
        {
            pool.Slots.Release();
            throw;
        }
    }

    /// <summary>
    /// Gives a session back. A healthy session is kept for reuse; any other is
    /// disconnected. Returning a session twice has no further effect.
    /// </summary>
    public static void ReturnConnection(string poolKey, TSession session) => Release(poolKey, session, keep: true);

    /// <summary>
    /// Disconnects a session handed out by the pool and frees its slot, for owners that
    /// know the session must not be reused.
    /// </summary>
    public static void DiscardConnection(string poolKey, TSession session) => Release(poolKey, session, keep: false);

    private static void Release(string poolKey, TSession session, bool keep)
    {
        var pool = PoolFor(poolKey, PoolOptions.Default);
        bool wasLeased = pool.Leased.TryRemove(session, out _);

        // A session that was not handed out by the pool (seeded by a caller) is accepted
        // once; one already idle in the pool is not added again.
        bool alreadyIdle = pool.Idle.Any(i => ReferenceEquals(i.Session, session));

        if (keep && session.CanBeReused && !alreadyIdle)
        {
            pool.Idle.Push((session, DateTime.UtcNow));
            Db2Logger.Debug($"[{nameof(HostServerConnectionPool<TSession>)}] Session returned to pool. Idle sessions: {pool.Idle.Count}");
        }
        else if (!alreadyIdle)
        {
            Db2Logger.Debug($"[{nameof(HostServerConnectionPool<TSession>)}] Session not reusable: disconnecting it.");
            session.Disconnect();
        }

        if (wasLeased)
            pool.Slots.Release();
    }

    /// <summary>
    /// Disconnects every idle session. Sessions in use are unaffected until returned.
    /// </summary>
    public static void ClearAllPools()
    {
        Db2Logger.Info($"[{nameof(HostServerConnectionPool<TSession>)}] Clearing all pools");
        foreach (var pool in _pools.Values)
        {
            while (pool.Idle.TryPop(out var idle))
                idle.Session.Disconnect();
        }
    }

    /// <summary>Number of idle sessions held for a key (for diagnostics and tests).</summary>
    public static int IdleCount(string poolKey)
        => _pools.TryGetValue(poolKey, out var pool) ? pool.Idle.Count : 0;
}
