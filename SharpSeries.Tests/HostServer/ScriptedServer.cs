using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;

namespace SharpSeries.Tests.HostServer;

/// <summary>
/// A loopback server that reads framed requests and answers each with the packets its
/// script returns (none, one or several). Framing is either the host-server 4-byte
/// length or the DDM 2-byte DSS length (a chain of DSSs is read up to the last one
/// without the chained flag).
/// </summary>
internal sealed class ScriptedServer : IDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly Func<byte[], IEnumerable<byte[]>> _script;
    private readonly bool _ddm;
    private readonly object _gate = new();
    private readonly List<byte[]> _requests = new();
    private TcpClient? _client;

    public ScriptedServer(Func<byte[], IEnumerable<byte[]>> script, bool ddm = false)
    {
        _script = script;
        _ddm = ddm;
        _listener.Start();
        _ = Task.Run(ServeAsync);
    }

    public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

    public List<byte[]> Requests { get { lock (_gate) return _requests.ToList(); } }

    private async Task ServeAsync()
    {
        try
        {
            _client = await _listener.AcceptTcpClientAsync();
            var stream = _client.GetStream();
            while (true)
            {
                byte[]? request = _ddm ? await ReadDdmChainAsync(stream) : await ReadHostServerAsync(stream);
                if (request == null) return;
                lock (_gate) _requests.Add(request);
                foreach (var reply in _script(request))
                    await stream.WriteAsync(reply);
            }
        }
        catch (Exception ex) when (ex is IOException or ObjectDisposedException or SocketException) { }
        catch (Exception)
        {
            // A failing script closes the connection so the client fails instead of waiting.
            _client?.Dispose();
            throw;
        }
    }

    private static async Task<byte[]?> ReadHostServerAsync(NetworkStream s)
    {
        var len = new byte[4];
        if (!await ReadExactAsync(s, len)) return null;
        var packet = new byte[BinaryPrimitives.ReadInt32BigEndian(len)];
        len.CopyTo(packet, 0);
        return await ReadExactAsync(s, packet.AsMemory(4)) ? packet : null;
    }

    private static async Task<byte[]?> ReadDdmChainAsync(NetworkStream s)
    {
        var all = new List<byte>();
        while (true)
        {
            var len = new byte[2];
            if (!await ReadExactAsync(s, len)) return all.Count == 0 ? null : all.ToArray();
            var dss = new byte[BinaryPrimitives.ReadUInt16BigEndian(len)];
            len.CopyTo(dss, 0);
            if (!await ReadExactAsync(s, dss.AsMemory(2))) return null;
            all.AddRange(dss);
            if ((dss[3] & 0x40) == 0) return all.ToArray();
        }
    }

    private static async Task<bool> ReadExactAsync(NetworkStream s, Memory<byte> buffer)
    {
        int total = 0;
        while (total < buffer.Length)
        {
            int r = await s.ReadAsync(buffer.Slice(total));
            if (r == 0) return false;
            total += r;
        }
        return true;
    }

    public void Dispose()
    {
        _client?.Dispose();
        _listener.Stop();
    }
}
