using System.Net.Sockets;
using SharpSeries.Logging;
using System.Buffers.Binary;

namespace SharpSeries.Network;

internal class HostServerStream : IDisposable
{
    private TcpClient _client;
    private Stream _stream;
    private string _host = string.Empty;
    private int _port;

    public HostServerStream()
    {
        // Requests that ask for no reply (Create RPB, Close cursor, Delete RPB) are followed
        // at once by the next request: without NoDelay, Nagle's algorithm would hold that
        // one back until the server's delayed ACK, adding tens of milliseconds to it.
        _client = new TcpClient { NoDelay = true };
        _stream = Stream.Null;
    }

    /// <summary>Seconds of idleness before TCP keep-alive probes start; 0 leaves keep-alive off.</summary>
    public int KeepAliveSeconds { get; set; }

    public Task ConnectAsync(string host, int port, CancellationToken cancellationToken = default)
        => ConnectAsync(host, port, tls: null, cancellationToken);

    /// <summary>
    /// Opens the TCP connection and, with <paramref name="tls"/>, negotiates TLS over it
    /// (the host servers' secure ports, 9470-9476). The server certificate is checked
    /// against the host name unless <see cref="SharpSeries.HostServer.TlsOptions.TrustServerCertificate"/> is set.
    /// </summary>
    public async Task ConnectAsync(string host, int port, SharpSeries.HostServer.TlsOptions? tls, CancellationToken cancellationToken = default)
    {
        _host = host;
        _port = port;
        Db2Logger.Trace($"[{nameof(HostServerStream)}] Attempting TCP connection to {_host}:{_port}");
        
        if (KeepAliveSeconds > 0)
        {
            var socket = _client.Client;
            socket.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.KeepAlive, true);
#if NET
            try
            {
                socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveTime, KeepAliveSeconds);
                socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveInterval, Math.Max(1, KeepAliveSeconds / 4));
            }
            catch (Exception ex) when (ex is SocketException or PlatformNotSupportedException)
            {
                Db2Logger.Debug($"[{nameof(HostServerStream)}] Keep-alive timing not supported here ({ex.Message}); using the system's.");
            }
#else
            // .NET Standard 2.0 cannot set the probe timing: the system's applies.
#endif
        }
#if NET
        await _client.ConnectAsync(host, port, cancellationToken).ConfigureAwait(false);
#else
        using (cancellationToken.Register(() => _client.Dispose()))
        {
            try { await _client.ConnectAsync(host, port).ConfigureAwait(false); }
            catch (Exception) when (cancellationToken.IsCancellationRequested) { throw new OperationCanceledException(cancellationToken); }
        }
#endif
        _stream = _client.GetStream();
        
        if (_client.Client.RemoteEndPoint != null)
        {
            Db2Logger.Trace($"[{nameof(HostServerStream)}] Physical TCP connection established to {_client.Client.RemoteEndPoint}");
        }

        if (tls != null)
        {
#if NET
            var ssl = new System.Net.Security.SslStream(_stream, leaveInnerStreamOpen: false);
            var options = new System.Net.Security.SslClientAuthenticationOptions
            {
                TargetHost = tls.TargetHost ?? host,
                EnabledSslProtocols = System.Security.Authentication.SslProtocols.None, // the operating system's choice: TLS 1.2 or 1.3
            };
            if (tls.TrustServerCertificate)
                options.RemoteCertificateValidationCallback = (_, _, _, _) => true;
            try
            {
                await ssl.AuthenticateAsClientAsync(options, cancellationToken).ConfigureAwait(false);
#else
            var ssl = tls.TrustServerCertificate
                ? new System.Net.Security.SslStream(_stream, false, (_, _, _, _) => true)
                : new System.Net.Security.SslStream(_stream, false);
            try
            {
                // SslProtocols.None: the operating system's choice.
                await ssl.AuthenticateAsClientAsync(tls.TargetHost ?? host, null, System.Security.Authentication.SslProtocols.None, checkCertificateRevocation: false).ConfigureAwait(false);
#endif
            }
            catch (System.Security.Authentication.AuthenticationException ex)
            {
                ssl.Dispose();
                throw new System.Security.Authentication.AuthenticationException(
                    $"TLS negotiation with {host}:{port} failed: {ex.Message}" +
                    (tls.TrustServerCertificate ? "" : " If the server uses a self-signed or private CA certificate, trust that CA on this machine, or set TrustServerCertificate=true for a test system."), ex);
            }
            _stream = ssl;
#if NET
            string cipher = ssl.NegotiatedCipherSuite.ToString();
#else
            string cipher = ssl.CipherAlgorithm.ToString();
#endif
            Db2Logger.Debug($"[{nameof(HostServerStream)}] TLS established with {host}:{port} ({ssl.SslProtocol}, {cipher}).");
        }
    }

    /// <summary>True when the connection is encrypted with TLS.</summary>
    public bool IsEncrypted => _stream is System.Net.Security.SslStream { IsEncrypted: true };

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
