using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using SharpSeries.Encoding;

namespace SharpSeries.Tests.HostServer;

/// <summary>
/// A scripted stand-in for the IBM i remote command host server on loopback. It answers
/// the sign-on (seed exchange 0x7001, start server 0x7002) and exchange attributes
/// (0x1001) itself, so a real <see cref="SharpSeries.Commands.CommandConnection"/> can
/// connect with "Port=" pointing at it, then hands run command (0x1002) and call
/// program (0x1003) requests to <see cref="Handler"/>.
/// </summary>
internal sealed class FakeRemoteCommandServer : IDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly Task _serveTask;
    private readonly object _gate = new();
    private readonly List<byte[]> _requests = new();
    private readonly List<TcpClient> _clients = new();

    /// <summary>The data stream level reported by the exchange attributes reply.</summary>
    public int DataStreamLevel { get; set; } = 12;

    /// <summary>Builds the reply to a run command or call program request.</summary>
    public Func<byte[], byte[]> Handler { get; set; } = request => Reply(0x8002, rc: 0, Array.Empty<byte>());

    public FakeRemoteCommandServer()
    {
        _listener.Start();
        _serveTask = Task.Run(AcceptAsync);
    }

    public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

    public string ConnectionString => $"Server=127.0.0.1;Port={Port};User ID=TESTER;Password=secret;Pooling=false";

    /// <summary>Requests received so far, sign-on included.</summary>
    public List<byte[]> Requests { get { lock (_gate) return _requests.ToList(); } }

    /// <summary>Run command and call program requests only.</summary>
    public List<byte[]> CommandRequests => Requests.Where(r => ReqRep(r) is 0x1002 or 0x1003).ToList();

    public static ushort ReqRep(byte[] packet) => BinaryPrimitives.ReadUInt16BigEndian(packet.AsSpan(18, 2));

    /// <summary>A remote command server reply: header, return code at 20, then <paramref name="body"/>.</summary>
    public static byte[] Reply(ushort replyId, int rc, byte[] body)
    {
        byte[] packet = new byte[22 + body.Length];
        BinaryPrimitives.WriteInt32BigEndian(packet, packet.Length);
        BinaryPrimitives.WriteUInt16BigEndian(packet.AsSpan(6), 0xE008);
        BinaryPrimitives.WriteUInt16BigEndian(packet.AsSpan(18), replyId);
        BinaryPrimitives.WriteUInt16BigEndian(packet.AsSpan(20), (ushort)rc);
        body.CopyTo(packet, 22);
        return packet;
    }

    private async Task AcceptAsync()
    {
        while (true)
        {
            TcpClient client;
            try { client = await _listener.AcceptTcpClientAsync(); }
            catch (Exception) { return; }
            lock (_gate) _clients.Add(client);
            _ = Task.Run(() => ServeAsync(client));
        }
    }

    private async Task ServeAsync(TcpClient client)
    {
        try
        {
            var stream = client.GetStream();
            while (true)
            {
                byte[] header = new byte[4];
                if (!await ReadAsync(stream, header)) return;
                int length = BinaryPrimitives.ReadInt32BigEndian(header);
                byte[] packet = new byte[length];
                header.CopyTo(packet, 0);
                if (!await ReadAsync(stream, packet.AsMemory(4))) return;
                lock (_gate) _requests.Add(packet);

                byte[] reply = ReqRep(packet) switch
                {
                    0x7001 => SignOnReply(0xF001, 32),
                    0x7002 => SignOnReply(0xF002, 24),
                    0x1001 => ExchangeAttributesReply(),
                    _ => Handler(packet),
                };
                await stream.WriteAsync(reply);
            }
        }
        catch (Exception)
        {
            // Connection dropped by the client.
        }
    }

    private static byte[] SignOnReply(ushort replyId, int length)
    {
        byte[] packet = new byte[length];
        BinaryPrimitives.WriteInt32BigEndian(packet, length);
        BinaryPrimitives.WriteUInt16BigEndian(packet.AsSpan(6), 0xE008);
        BinaryPrimitives.WriteUInt16BigEndian(packet.AsSpan(18), replyId);
        // Return code 0 at 20; for the seed reply an all-zero seed at 24 and password level 0 (DES).
        return packet;
    }

    private byte[] ExchangeAttributesReply()
    {
        byte[] body = new byte[14];
        BinaryPrimitives.WriteInt32BigEndian(body, 37);                         // CCSID at 22
        BinaryPrimitives.WriteUInt16BigEndian(body.AsSpan(12), (ushort)DataStreamLevel); // level at 34
        return Reply(0x8001, 0, body);
    }

    private static async Task<bool> ReadAsync(NetworkStream stream, Memory<byte> buffer)
    {
        int read = 0;
        while (read < buffer.Length)
        {
            int n = await stream.ReadAsync(buffer[read..]);
            if (n == 0) return false;
            read += n;
        }
        return true;
    }

    public void Dispose()
    {
        _listener.Stop();
        lock (_gate) foreach (var c in _clients) c.Dispose();
        try { _serveTask.Wait(TimeSpan.FromSeconds(2)); } catch (AggregateException) { }
    }

    // ---- Message builders shared by the tests ----

    /// <summary>A length-prefixed field: length (4) then data.</summary>
    public static byte[] Field(byte[] data)
    {
        byte[] result = new byte[4 + data.Length];
        BinaryPrimitives.WriteInt32BigEndian(result, data.Length);
        data.CopyTo(result, 4);
        return result;
    }

    public static byte[] Int32(int value)
    {
        byte[] result = new byte[4];
        BinaryPrimitives.WriteInt32BigEndian(result, value);
        return result;
    }

    public static byte[] Int16(int value)
    {
        byte[] result = new byte[2];
        BinaryPrimitives.WriteUInt16BigEndian(result, (ushort)value);
        return result;
    }

    public static byte[] E(string s) => CcsidConverter.GetBytes(37, s);

    /// <summary>Wraps message fields in an LL/CP block.</summary>
    public static byte[] Block(ushort codePoint, byte[] content)
        => [.. Int32(6 + content.Length), .. Int16(codePoint), .. content];

    /// <summary>A code point 0x1107 (data stream level 11+) message.</summary>
    public static byte[] Message1107(string id, string type, int severity, string text, string help, byte[] substitution, byte[]? key = null)
    {
        byte[] content =
        [
            .. Int32(4), .. Int32(severity),
            .. Field(E(id)), .. Field(E(type)), .. Field(key ?? [0, 0, 0, 1]),
            .. Field(E("QCPFMSG   ")), .. Field(E("*LIBL     ")), .. Field(E("QSYS      ")),
            .. Field(E("QZRCSRVS  ")), .. Field(E("QUSER     ")), .. Field(E("123456")),
            .. Field(E("QCMD")), .. Field(E("0000")), .. Field(E("1261214")), .. Field(E("101500")),
            .. Field(E("QZRCSRVS")), .. Field(E("0000")),
            .. Field(E("1")), .. Field(E("0")),
            .. Int32(4), .. Int32(0), .. Int32(4), .. Int32(0),
            .. Field(E("*NO      ")),
            .. Int32(4), .. Int32(37), .. Int32(4), .. Int32(65535),
            .. Field(substitution), .. Field(E(text)), .. Field(E(help)),
        ];
        return Block(0x1107, content);
    }

    /// <summary>A run command reply carrying messages.</summary>
    public static byte[] MessagesReply(ushort replyId, int rc, params byte[][] messages)
        => Reply(replyId, rc, [.. Int16(messages.Length), .. messages.SelectMany(m => m)]);
}
