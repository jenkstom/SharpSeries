using System.Net;
using System.Net.Sockets;
using SharpSeries.DataQueues;
using SharpSeries.RecordAccess;
using Xunit;

namespace SharpSeries.Tests.HostServer;

/// <summary>
/// A firewall or proxy that accepts a port but does not forward it closes the connection
/// before the server's first reply. The error must name the service and port.
/// </summary>
public class ClosedPortTests
{
    /// <summary>Accepts connections on a loopback port and closes each at once.</summary>
    private sealed class ClosingListener : IDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        public int Port { get; }

        public ClosingListener()
        {
            _listener.Start();
            Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
            _ = Task.Run(async () =>
            {
                try
                {
                    while (true)
                    {
                        using var client = await _listener.AcceptTcpClientAsync();
                        client.Close();
                    }
                }
                catch (Exception) { }
            });
        }

        public void Dispose() => _listener.Stop();
    }

    [Fact]
    public async Task HostServerClosedBeforeSeedExchangeNamesServiceAndPort()
    {
        using var listener = new ClosingListener();
        using var dq = new DataQueueConnection($"Server=127.0.0.1;Port={listener.Port};User ID=U;Password=P;Pooling=false");
        var ex = await Assert.ThrowsAsync<IOException>(() => dq.OpenAsync());
        Assert.Contains("as-dtaq", ex.Message);
        Assert.Contains($"127.0.0.1:{listener.Port}", ex.Message);
        Assert.Contains("firewall", ex.Message);
    }

    [Fact]
    public async Task DdmServerClosedBeforeExcsatNamesPort()
    {
        using var listener = new ClosingListener();
        using var file = new RecordFile($"Server=127.0.0.1;User ID=U;Password=P", "LIB", "FILE") { Port = listener.Port };
        var format = new RecordFormat("FMT", [new RecordField("A", RecordFieldType.Char, 1)]);
        var ex = await Assert.ThrowsAsync<IOException>(() => file.OpenAsync(format));
        Assert.Contains("DDM server", ex.Message);
        Assert.Contains($"127.0.0.1:{listener.Port}", ex.Message);
        Assert.Contains("firewall", ex.Message);
    }
}
