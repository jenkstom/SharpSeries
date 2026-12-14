using System.Net;
using System.Net.Sockets;
using SharpSeries.HostServer;
using SharpSeries.Pool;
using SharpSeries.Tests.HostServer;

namespace SharpSeries.Tests.Pool;

/// <summary>
/// Tests the generic host-server session pool without signing on: the factory connects
/// sessions to a loopback listener that accepts and holds every connection.
/// </summary>
public sealed class HostServerConnectionPoolTests : IDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly List<TcpClient> _accepted = new();
    private readonly string _key = $"test-{Guid.NewGuid():N}";
    private int _factoryCalls;

    public HostServerConnectionPoolTests()
    {
        _listener.Start();
        _ = Task.Run(async () =>
        {
            try
            {
                while (true)
                {
                    var client = await _listener.AcceptTcpClientAsync();
                    lock (_accepted) _accepted.Add(client);
                }
            }
            catch { /* listener stopped */ }
        });
    }

    private int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

    private async Task<HostServerConnectionManager> Factory(CancellationToken ct)
    {
        Interlocked.Increment(ref _factoryCalls);
        return await TestDatabaseSession.AttachAsync(Port);
    }

    private Task<HostServerConnectionManager> GetAsync(PoolOptions? options = null)
        => HostServerConnectionPool<HostServerConnectionManager>.GetConnectionAsync(_key, Factory, CancellationToken.None, options);

    private void Return(HostServerConnectionManager session)
        => HostServerConnectionPool<HostServerConnectionManager>.ReturnConnection(_key, session);

    [Fact]
    public async Task ReturnedSessionIsReusedWithoutInvokingFactory()
    {
        var first = await GetAsync();
        Return(first);
        var second = await GetAsync();

        Assert.Same(first, second);
        Assert.Equal(1, _factoryCalls);
    }

    [Fact]
    public async Task DistinctKeysGetDistinctSessions()
    {
        var a = await GetAsync();
        var b = await HostServerConnectionPool<HostServerConnectionManager>.GetConnectionAsync(_key + "-other", Factory, CancellationToken.None);

        Assert.NotSame(a, b);
        Assert.Equal(2, _factoryCalls);
    }

    [Fact]
    public async Task BrokenSessionIsDisconnectedNotPooled()
    {
        var session = await GetAsync();
        session.Disconnect(); // stands in for any transport failure, which marks the session broken

        Return(session);

        Assert.Equal(0, HostServerConnectionPool<HostServerConnectionManager>.IdleCount(_key));
        Assert.NotSame(session, await GetAsync());
    }

    [Fact]
    public async Task SessionWhoseServerHungUpIsReplacedOnCheckout()
    {
        var session = await GetAsync();
        Return(session);

        // The server closes its end while the session sits idle.
        await Task.Delay(50);
        lock (_accepted) _accepted.ForEach(c => c.Close());
        await Task.Delay(50);

        var next = await GetAsync();
        Assert.NotSame(session, next);
        Assert.Equal(2, _factoryCalls);
    }

    [Fact]
    public async Task IdleSessionsOlderThanTheIdleTimeoutAreClosed()
    {
        var options = new PoolOptions(10, TimeSpan.FromSeconds(5), TimeSpan.Zero);
        var session = await GetAsync(options);
        Return(session);
        await Task.Delay(20);

        Assert.NotSame(session, await GetAsync(options));
        Assert.False(session.CanBeReused);
    }

    [Fact]
    public async Task FullPoolWaitsThenTimesOut()
    {
        var options = new PoolOptions(1, TimeSpan.FromMilliseconds(200), TimeSpan.FromMinutes(5));
        var held = await GetAsync(options);

        await Assert.ThrowsAsync<TimeoutException>(() => GetAsync(options));

        // Returning the session frees the slot for a waiter.
        var waiter = GetAsync(options with { AcquireTimeout = TimeSpan.FromSeconds(5) });
        Return(held);
        Assert.Same(held, await waiter);
    }

    [Fact]
    public async Task ReturningTwiceDoesNotPoolTheSessionTwice()
    {
        var session = await GetAsync();
        Return(session);
        Return(session);

        Assert.Equal(1, HostServerConnectionPool<HostServerConnectionManager>.IdleCount(_key));
        Assert.Same(session, await GetAsync());
        Assert.NotSame(session, await GetAsync());
    }

    public void Dispose()
    {
        HostServerConnectionPool<HostServerConnectionManager>.ClearAllPools();
        _listener.Stop();
        lock (_accepted) _accepted.ForEach(c => c.Dispose());
    }
}
