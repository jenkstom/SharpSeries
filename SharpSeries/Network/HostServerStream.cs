using System.Net.Sockets;
using System.Net.Security;
using SharpSeries.Logging;
using System.Buffers.Binary;

namespace SharpSeries.Network;

public class HostServerStream : IDisposable
{
    private TcpClient _client;
    private Stream _stream;
    private string _host = string.Empty;
    private int _port;

    public HostServerStream()
    {
        _client = new TcpClient();
        _stream = Stream.Null;
    }

    public async Task ConnectAsync(string host, int port, CancellationToken cancellationToken = default)
    {
        _host = host;
        _port = port;
        Db2Logger.Trace($"[{nameof(HostServerStream)}] Attempting TCP connection to {_host}:{_port}");
        
        await _client.ConnectAsync(host, port, cancellationToken).ConfigureAwait(false);
        _stream = _client.GetStream();
        
        if (_client.Client.RemoteEndPoint != null)
        {
            Db2Logger.Trace($"[{nameof(HostServerStream)}] Physical TCP connection established to {_client.Client.RemoteEndPoint}");
        }
    }

    public async Task UpgradeToTlsAsync(string targetHost, CancellationToken cancellationToken = default)
    {
        Db2Logger.Trace($"[{nameof(HostServerStream)}] Upgrading connection to TLS/SSL for target: {targetHost}");
        var sslStream = new SslStream(_stream, false);
        await sslStream.AuthenticateAsClientAsync(targetHost).ConfigureAwait(false);
        _stream = sslStream;
    }

    /// <summary>
    /// Writes a packet. Its bytes are logged at Trace only when
    /// <see cref="Db2Logger.IncludeSensitiveData"/> is on and <paramref name="redact"/> is false:
    /// packets carry SQL text, row data and queue entries, and sign-on packets carry the
    /// password token, which is never logged.
    /// </summary>
    public async Task WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default, bool redact = false)
    {
        if (Db2Logger.Level <= Db2LogLevel.Trace)
        {
            string body = Db2Logger.IncludeSensitiveData && !redact ? ": " + Convert.ToHexString(buffer.Span) : "";
            Db2Logger.Trace($"[{nameof(HostServerStream)}] --> SEND to {_host}:{_port} [{buffer.Length} bytes]{body}");
        }
        await _stream.WriteAsync(buffer, cancellationToken).ConfigureAwait(false);
    }

    public async Task<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        int bytesRead = await _stream.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
        
        if (bytesRead > 0 && Db2Logger.Level <= Db2LogLevel.Trace)
        {
            string body = Db2Logger.IncludeSensitiveData ? ": " + Convert.ToHexString(buffer.Span.Slice(0, bytesRead)) : "";
            Db2Logger.Trace($"[{nameof(HostServerStream)}] <-- RECV from {_host}:{_port} [{bytesRead} bytes]{body}");
        }
        
        return bytesRead;
    }

    /// <summary>
    /// True while the socket is connected and the server has not closed its end.
    /// A closed peer shows up as "readable with nothing to read"; a server that sent
    /// unsolicited data also fails the check, since the session is out of step.
    /// </summary>
    public bool IsAlive
    {
        get
        {
            try
            {
                var socket = _client.Client;
                if (socket == null || !socket.Connected) return false;
                return !socket.Poll(0, SelectMode.SelectRead) && socket.Available == 0;
            }
            catch (Exception ex) when (ex is ObjectDisposedException or SocketException)
            {
                return false;
            }
        }
    }

    public void Dispose()
    {
        _stream?.Dispose();
        _client?.Dispose();
    }
}
