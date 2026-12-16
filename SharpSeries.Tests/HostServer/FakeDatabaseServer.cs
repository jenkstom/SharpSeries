using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using SharpSeries.Encoding;
using SharpSeries.HostServer;
using SharpSeries.Network;

namespace SharpSeries.Tests.HostServer;

/// <summary>
/// A scripted stand-in for the IBM i database host server, listening on loopback.
/// It reads length-prefixed request packets, records them, and answers each with a
/// reply built by <see cref="Respond"/>. Sign-on is skipped: tests attach a
/// <see cref="TestDatabaseSession"/> straight to the listener.
/// </summary>
internal sealed class FakeDatabaseServer : IDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly Task _serveTask;
    private readonly object _gate = new();
    private readonly List<byte[]> _requests = new();
    private TcpClient? _client;

    /// <summary>Blocks of rows returned by the open request, then by each fetch, in order.</summary>
    public Queue<RowBlock> Blocks { get; } = new();

    /// <summary>
    /// How many result sets a CALL reports (SQLERRD(2) of its SQLCA). Each is opened with
    /// Open, Describe and Fetch, which then answers with the next of <see cref="Blocks"/>.
    /// </summary>
    public int CallResultSets { get; set; }

    /// <summary>When set, the next reply carries this ReqRep ID instead of 0x2800.</summary>
    public ushort? NextReplyIdOverride { get; set; }

    /// <summary>When set, the server holds every reply until this task completes.</summary>
    public TaskCompletionSource? HoldReplies { get; set; }

    /// <summary>Columns described by the prepare reply: one INTEGER column named "N".</summary>
    public const int RowSize = 4;

    /// <summary>The name the data format gives the one column, as the server sends it (blank padding included).</summary>
    public string ColumnName { get; set; } = "N";

    /// <summary>Answers a request before the built-in rules; null falls through to them.</summary>
    public Func<byte[], byte[]?>? Responder { get; set; }

    /// <summary>RLE-compress every reply to a request that asks for it (ORS bit 0x00040000).</summary>
    public bool CompressReplies { get; set; }

    public FakeDatabaseServer()
    {
        _listener.Start();
        _serveTask = Task.Run(ServeAsync);
    }

    public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

    /// <summary>
    /// Snapshot of the requests received so far. Requests sent without asking for a reply
    /// (closing a cursor, deleting an RPB) may still be on their way when the client call
    /// returns, so this first waits until no request has arrived for a moment.
    /// </summary>
    public List<byte[]> Requests
    {
        get
        {
            int seen = -1;
            var deadline = DateTime.UtcNow.AddSeconds(2);
            while (DateTime.UtcNow < deadline)
            {
                int count;
                lock (_gate) count = _requests.Count;
                if (count == seen) break;
                seen = count;
                Thread.Sleep(30);
            }
            lock (_gate) return _requests.ToList();
        }
    }

    /// <summary>ReqRep IDs of the requests received so far.</summary>
    public List<ushort> RequestIds => Requests.Select(r => BinaryPrimitives.ReadUInt16BigEndian(r.AsSpan(18, 2))).ToList();

    /// <summary>
    /// SQL text of every statement executed, in order: Prepare and Execute (0x180D)
    /// requests, and prepares (0x1803) whose statement an Execute (0x1805) then ran.
    /// </summary>
    public List<string> ExecutedSql
    {
        get
        {
            var executed = new List<string>();
            var prepared = new Dictionary<ushort, string>();
            foreach (var r in Requests)
            {
                ushort id = BinaryPrimitives.ReadUInt16BigEndian(r.AsSpan(18, 2));
                ushort rpb = BinaryPrimitives.ReadUInt16BigEndian(r.AsSpan(34, 2));
                if (id == 0x180D) executed.Add(ReadExtendedSqlText(r));
                else if (id == 0x1803) prepared[rpb] = ReadExtendedSqlText(r);
                else if (id == 0x1805 && prepared.TryGetValue(rpb, out var sql)) executed.Add(sql);
            }
            return executed;
        }
    }

    /// <summary>The parameter marker data (0x381F) of every Execute or Open request, in order.</summary>
    public List<byte[]> ParameterData => Requests
        .Select(r => Parameter(r, 0x381F))
        .Where(d => d != null)
        .Select(d => d!)
        .ToList();

    /// <summary>The data of the first parameter <paramref name="codePoint"/> in a request, or null.</summary>
    public static byte[]? Parameter(byte[] packet, ushort codePoint)
    {
        int offset = 40;
        while (offset + 6 <= packet.Length)
        {
            int ll = BinaryPrimitives.ReadInt32BigEndian(packet.AsSpan(offset, 4));
            if (BinaryPrimitives.ReadUInt16BigEndian(packet.AsSpan(offset + 4, 2)) == codePoint)
                return packet.AsSpan(offset + 6, ll - 6).ToArray();
            offset += ll;
        }
        return null;
    }

    /// <summary>Extracts the 0x3831 UTF-16 statement text from a request packet.</summary>
    public static string ReadExtendedSqlText(byte[] packet)
    {
        int offset = 40;
        while (offset + 6 <= packet.Length)
        {
            int ll = BinaryPrimitives.ReadInt32BigEndian(packet.AsSpan(offset, 4));
            ushort cp = BinaryPrimitives.ReadUInt16BigEndian(packet.AsSpan(offset + 4, 2));
            if (cp == 0x3831)
            {
                int len = BinaryPrimitives.ReadInt32BigEndian(packet.AsSpan(offset + 8, 4));
                return System.Text.Encoding.BigEndianUnicode.GetString(packet, offset + 12, len);
            }
            offset += ll;
        }
        throw new InvalidOperationException("Packet carries no 0x3831 statement text.");
    }

    private async Task ServeAsync()
    {
        try
        {
            using var client = await _listener.AcceptTcpClientAsync();
            _client = client;
            var stream = client.GetStream();
            while (true)
            {
                byte[] header = new byte[4];
                if (!await ReadExactlyOrEndAsync(stream, header)) return;
                int length = BinaryPrimitives.ReadInt32BigEndian(header);
                byte[] packet = new byte[length];
                header.CopyTo(packet, 0);
                if (!await ReadExactlyOrEndAsync(stream, packet.AsMemory(4))) return;

                lock (_gate) _requests.Add(packet);
                byte[]? reply = Respond(packet);
                if (reply != null && CompressReplies && (packet[21] & 0x04) != 0)
                    reply = Compress(reply);
                if (reply == null) continue; // a request the server does not answer
                if (NextReplyIdOverride is ushort replyId)
                {
                    BinaryPrimitives.WriteUInt16BigEndian(reply.AsSpan(18, 2), replyId);
                    NextReplyIdOverride = null;
                }
                if (HoldReplies is { } hold)
                    await hold.Task;
                await stream.WriteAsync(reply);
            }
        }
        catch (Exception) when (!_listener.Server.IsBound)
        {
            // Listener stopped during dispose.
        }
        catch (IOException)
        {
            // Client went away.
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private static async Task<bool> ReadExactlyOrEndAsync(NetworkStream stream, Memory<byte> buffer)
    {
        int read = 0;
        while (read < buffer.Length)
        {
            int r = await stream.ReadAsync(buffer.Slice(read));
            if (r == 0) return false;
            read += r;
        }
        return true;
    }

    /// <summary>Compresses a reply the way the server does: header, LL, CP 0x3832, length, RLE data.</summary>
    public static byte[] Compress(byte[] reply)
    {
        byte[] rle = RleCompression.Compress(reply.AsSpan(40));
        byte[] packet = new byte[50 + rle.Length];
        reply.AsSpan(0, 40).CopyTo(packet);
        BinaryPrimitives.WriteInt32BigEndian(packet, packet.Length);
        packet[24] |= 0x80;
        BinaryPrimitives.WriteInt32BigEndian(packet.AsSpan(40, 4), rle.Length + 10);
        BinaryPrimitives.WriteUInt16BigEndian(packet.AsSpan(44, 2), RleCompression.CodePoint);
        BinaryPrimitives.WriteInt32BigEndian(packet.AsSpan(46, 4), reply.Length - 40);
        rle.CopyTo(packet, 50);
        return packet;
    }

    /// <summary>0x3807 SQLCA carrying <paramref name="sqlCode"/> and <paramref name="sqlState"/>.</summary>
    public static byte[] SqlCaBlock(int sqlCode, string sqlState)
    {
        byte[] block = SqlCaBlock(0);
        BinaryPrimitives.WriteInt32BigEndian(block.AsSpan(6 + 12, 4), sqlCode);
        CcsidConverter.GetBytes(37, sqlState).CopyTo(block, 6 + 131);
        return block;
    }

    private byte[]? Respond(byte[] request)
    {
        if (Responder?.Invoke(request) is { } custom) return custom;
        ushort id = BinaryPrimitives.ReadUInt16BigEndian(request.AsSpan(18, 2));
        // Like the real server, a request whose ORS bitmap asks for nothing gets no reply:
        // Create RPB, Delete RPB, Close cursor and Change Descriptor are sent that way.
        if (request.Length >= 24 && BinaryPrimitives.ReadUInt32BigEndian(request.AsSpan(20, 4)) == 0)
            return null;
        switch (id)
        {
            case 0x180D: // Prepare and execute
                string sql = ReadExtendedSqlText(request);
                if (sql.Contains("FAIL")) return Reply(2, -204);
                return sql.StartsWith("CALL") ? Reply(0, 0, SqlCaBlock(CallResultSets)) : Reply(0, 0);

            case 0x1E00: // Change descriptor: sent without asking for a reply
                return null;

            case 0x1805: // Execute a prepared statement
                return Reply(0, 0, SqlCaBlock(CallResultSets));

            case 0x1803: // Prepare and describe: one INTEGER column
                return ReadExtendedSqlText(request).Contains("FAIL") ? Reply(2, -204) : Reply(0, 0, FormatBlock());

            case 0x180E: // Open, describe, fetch
            case 0x180B: // Fetch
                var block = Blocks.Count > 0 ? Blocks.Dequeue() : new RowBlock(Array.Empty<int>(), 1, 100);
                // A procedure's result set was never prepared: its open asks for the format.
                bool wantsFormat = (BinaryPrimitives.ReadUInt32BigEndian(request.AsSpan(20, 4)) & 0x08000000) != 0;
                return wantsFormat
                    ? Reply(block.ErrorClass, block.ReturnCode, FormatBlock(), ResultDataBlock(block.Values))
                    : Reply(block.ErrorClass, block.ReturnCode, ResultDataBlock(block.Values));

            default: // Create RPB, commit, rollback, close cursor, ...
                return Reply(0, 0);
        }
    }

    /// <summary>Builds a 0x2800 reply carrying an error class, return code and LL/CP blocks.</summary>
    public static byte[] Reply(int errorClass, int returnCode, params byte[][] blocks)
    {
        int length = 40 + blocks.Sum(b => b.Length);
        byte[] reply = new byte[length];
        HostServerSessionBase.WriteHostServerEnvelope(reply, 0xE004, (uint)length, 20, 0x2800, 1);
        BinaryPrimitives.WriteUInt16BigEndian(reply.AsSpan(34, 2), (ushort)errorClass);
        BinaryPrimitives.WriteInt32BigEndian(reply.AsSpan(36, 4), returnCode);
        int offset = 40;
        foreach (var block in blocks)
        {
            block.CopyTo(reply, offset);
            offset += block.Length;
        }
        return reply;
    }

    /// <summary>0x3807 SQLCA reporting success and, in SQLERRD(2), a count of result sets.</summary>
    private static byte[] SqlCaBlock(int resultSets)
    {
        byte[] block = new byte[6 + 136];
        BinaryPrimitives.WriteInt32BigEndian(block.AsSpan(0, 4), block.Length);
        BinaryPrimitives.WriteUInt16BigEndian(block.AsSpan(4, 2), 0x3807);
        BinaryPrimitives.WriteInt32BigEndian(block.AsSpan(6 + 100, 4), resultSets);
        CcsidConverter.GetBytes(37, "00000").CopyTo(block, 6 + 131);
        return block;
    }

    /// <summary>0x3805 original data format: one nullable INTEGER column named <see cref="ColumnName"/>.</summary>
    private byte[] FormatBlock()
    {
        byte[] name = CcsidConverter.GetBytes(37, ColumnName);
        int dataLength = 10 + 54;
        byte[] block = new byte[6 + dataLength];
        BinaryPrimitives.WriteInt32BigEndian(block.AsSpan(0, 4), block.Length);
        BinaryPrimitives.WriteUInt16BigEndian(block.AsSpan(4, 2), 0x3805);
        int d = 6;
        BinaryPrimitives.WriteUInt16BigEndian(block.AsSpan(d + 4, 2), 1);       // field count
        BinaryPrimitives.WriteUInt16BigEndian(block.AsSpan(d + 6, 2), RowSize); // record size
        int f = d + 10;
        BinaryPrimitives.WriteUInt16BigEndian(block.AsSpan(f, 2), 497);         // INTEGER, nullable
        BinaryPrimitives.WriteUInt16BigEndian(block.AsSpan(f + 2, 2), 4);       // length
        BinaryPrimitives.WriteUInt16BigEndian(block.AsSpan(f + 8, 2), 37);      // CCSID
        BinaryPrimitives.WriteUInt16BigEndian(block.AsSpan(f + 18, 2), (ushort)name.Length);
        BinaryPrimitives.WriteUInt16BigEndian(block.AsSpan(f + 20, 2), 37);
        name.CopyTo(block, f + 22);
        return block;
    }

    /// <summary>0x3806 original result data holding one INTEGER per row, no indicators.</summary>
    private static byte[] ResultDataBlock(int[] values)
    {
        byte[] block = new byte[6 + 14 + values.Length * RowSize];
        BinaryPrimitives.WriteInt32BigEndian(block.AsSpan(0, 4), block.Length);
        BinaryPrimitives.WriteUInt16BigEndian(block.AsSpan(4, 2), 0x3806);
        int d = 6;
        BinaryPrimitives.WriteInt32BigEndian(block.AsSpan(d + 4, 4), values.Length); // row count
        BinaryPrimitives.WriteUInt16BigEndian(block.AsSpan(d + 8, 2), 1);            // column count
        BinaryPrimitives.WriteUInt16BigEndian(block.AsSpan(d + 10, 2), 0);           // indicator size
        BinaryPrimitives.WriteUInt16BigEndian(block.AsSpan(d + 12, 2), RowSize);     // row size
        for (int i = 0; i < values.Length; i++)
            BinaryPrimitives.WriteInt32BigEndian(block.AsSpan(d + 14 + i * RowSize, 4), values[i]);
        return block;
    }

    public void Dispose()
    {
        _listener.Stop();
        _client?.Dispose();
        try { _serveTask.Wait(TimeSpan.FromSeconds(2)); } catch { }
    }
}

/// <summary>A block of INTEGER rows plus the error class and return code that accompany it.</summary>
internal sealed record RowBlock(int[] Values, int ErrorClass = 0, int ReturnCode = 0);

/// <summary>
/// A database session that skips the port mapper and sign-on and talks directly to a
/// <see cref="FakeDatabaseServer"/>.
/// </summary>
internal sealed class TestDatabaseSession : HostServerConnectionManager
{
    public static Task<TestDatabaseSession> AttachAsync(FakeDatabaseServer server) => AttachAsync(server.Port);

    /// <summary>Connects a session to any loopback listener.</summary>
    public static async Task<TestDatabaseSession> AttachAsync(int port)
    {
        var session = new TestDatabaseSession();
        session._stream = new HostServerStream();
        await session._stream.ConnectAsync("127.0.0.1", port);
        return session;
    }
}
