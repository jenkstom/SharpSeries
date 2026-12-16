using System.Collections.Concurrent;
using SharpSeries.HostServer;
using SharpSeries.Logging;

namespace SharpSeries.Pool;

/// <summary>Limits applied to one pool (one connection string).</summary>
/// <param name="MaxPoolSize">Most sessions open at once for the key, in use or idle.</param>
/// <param name="AcquireTimeout">How long to wait for a free slot when the pool is full.</param>
/// <param name="IdleTimeout">Idle sessions older than this are closed instead of reused.</param>
internal sealed record PoolOptions(int MaxPoolSize, TimeSpan AcquireTimeout, TimeSpan IdleTimeout)
{
    /// <summary>Sessions kept open even when idle: the pool signs them on in the background after first use, and idle ones are not closed below this count.</summary>
    public int MinPoolSize { get; init; }

    /// <summary>Sessions older than this are closed instead of reused; <see cref="TimeSpan.Zero"/> for no limit.</summary>
    public TimeSpan ConnectionLifetime { get; init; }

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
internal static class HostServerConnectionPool<TSession> where TSession : HostServerSessionBase
{
    private sealed class Pool
    {
        public Pool(PoolOptions options)
        {
            Options = options;
            int max = Math.Max(1, options.MaxPoolSize);
            Slots = new SemaphoreSlim(max, max);
        }

        public PoolOptions Options;

        public readonly ConcurrentStack<(TSession Session, DateTime IdleSince)> Idle = new();

        // Sessions handed out by this pool, each holding one slot until returned, with the
        // pool generation they were created in: ClearPool moves the generation on.
        public readonly ConcurrentDictionary<TSession, int> Leased = new(ReferenceEqualityComparer.Instance);

        public readonly ConcurrentDictionary<TSession, int> Generations = new(ReferenceEqualityComparer.Instance);

        public readonly SemaphoreSlim Slots;

        public int Generation;

        public int Warming; // 1 while a background fill up to MinPoolSize runs
    }

    // Pool keys contain passwords: they are never logged.
    private static readonly ConcurrentDictionary<string, Pool> _pools = new();

    private static Pool PoolFor(string poolKey, PoolOptions options)
        => _pools.GetOrAdd(poolKey, _ => new Pool(options));

    private static Pool? ExistingPool(string poolKey) => _pools.TryGetValue(poolKey, out var pool) ? pool : null;

    private static bool Expired(Pool pool, TSession session)
        => pool.Options.ConnectionLifetime > TimeSpan.Zero && DateTime.UtcNow - session.CreatedUtc > pool.Options.ConnectionLifetime
        || (pool.Generations.TryGetValue(session, out int generation) && generation != Volatile.Read(ref pool.Generation));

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
        pool.Options = options;

        if (!await pool.Slots.WaitAsync(options.AcquireTimeout, cancellationToken).ConfigureAwait(false))
            throw new TimeoutException(
                $"No connection became free within {options.AcquireTimeout.TotalSeconds:0} seconds: all {options.MaxPoolSize} pooled connections are in use. " +
                "Close connections promptly (a using block), or raise 'Max Pool Size'.");

        try
        {
            while (pool.Idle.TryPop(out var idle))
            {
                // Idle too long (unless the pool is at its minimum), past its lifetime, from
                // before a ClearPool, or broken: close it and try the next.
                bool idleTooLong = DateTime.UtcNow - idle.IdleSince > options.IdleTimeout
                    && pool.Idle.Count + pool.Leased.Count >= options.MinPoolSize;
                if (idleTooLong || Expired(pool, idle.Session) || !idle.Session.CanBeReused)
                {
                    pool.Generations.TryRemove(idle.Session, out _);
                    Db2Logger.Debug($"[{nameof(HostServerConnectionPool<TSession>)}] Discarding a stale or broken pooled session.");
                    idle.Session.Disconnect();
                    continue;
                }

                pool.Leased[idle.Session] = 0;
                WarmUp(poolKey, pool, factory);
                Db2Logger.Debug($"[{nameof(HostServerConnectionPool<TSession>)}] Session retrieved from pool. Idle sessions left: {pool.Idle.Count}");
                return idle.Session;
            }

            Db2Logger.Info($"[{nameof(HostServerConnectionPool<TSession>)}] No idle session. Creating a new physical session.");
            var session = await factory(cancellationToken).ConfigureAwait(false);
            pool.Generations[session] = Volatile.Read(ref pool.Generation);
            pool.Leased[session] = 0;
            WarmUp(poolKey, pool, factory);
            return session;
        }
        catch
        {
            pool.Slots.Release();
            throw;
        }
    }

    // Signs on sessions in the background until the pool holds MinPoolSize of them.
    private static void WarmUp(string poolKey, Pool pool, Func<CancellationToken, Task<TSession>> factory)
    {
        if (pool.Options.MinPoolSize <= 0 || Interlocked.CompareExchange(ref pool.Warming, 1, 0) != 0) return;
        _ = Task.Run(async () =>
        {
            try
            {
                while (pool.Idle.Count + pool.Leased.Count < pool.Options.MinPoolSize && pool.Slots.Wait(0))
                {
                    TSession session;
                    try
                    {
                        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
                        session = await factory(timeout.Token).ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        pool.Slots.Release();
                        Db2Logger.Warn($"[{nameof(HostServerConnectionPool<TSession>)}] Could not sign on a session for Min Pool Size: {ex.Message}");
                        return;
                    }
                    pool.Generations[session] = Volatile.Read(ref pool.Generation);
                    pool.Idle.Push((session, DateTime.UtcNow));
                    pool.Slots.Release();
                }
            }
            finally { Volatile.Write(ref pool.Warming, 0); }
        });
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
        if (keep && Expired(pool, session))
        {
            Db2Logger.Debug($"[{nameof(HostServerConnectionPool<TSession>)}] Session past its lifetime or cleared: disconnecting it.");
            keep = false;
        }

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
            pool.Generations.TryRemove(session, out _);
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
        foreach (var key in _pools.Keys)
            ClearPool(key);
    }

    /// <summary>
    /// Disconnects the idle sessions held for <paramref name="poolKey"/>; sessions in use
    /// are disconnected when they come back instead of being pooled again.
    /// </summary>
    public static void ClearPool(string poolKey)
    {
        if (ExistingPool(poolKey) is not { } pool) return;
        Interlocked.Increment(ref pool.Generation);
        foreach (var session in pool.Leased.Keys)
            pool.Generations.TryAdd(session, -1); // a seeded session: also not reused
        while (pool.Idle.TryPop(out var idle))
        {
            pool.Generations.TryRemove(idle.Session, out _);
            idle.Session.Disconnect();
        }
    }

    /// <summary>Number of idle sessions held for a key (for diagnostics and tests).</summary>
    public static int IdleCount(string poolKey)
        => _pools.TryGetValue(poolKey, out var pool) ? pool.Idle.Count : 0;
}
