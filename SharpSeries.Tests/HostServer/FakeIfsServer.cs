using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using SharpSeries.HostServer;
using SharpSeries.Ifs;
using SharpSeries.Network;

namespace SharpSeries.Tests.HostServer;

/// <summary>
/// A loopback file host server backed by an in-memory file system. It answers the
/// exchange attributes, open, read, write, close, commit, change attributes, list
/// attributes, create/delete directory, delete file and rename requests the way the
/// IBM i file server does, including chained read and list replies.
/// </summary>
internal sealed class FakeIfsServer : IDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly Task _serveTask;
    private readonly object _gate = new();
    private readonly List<byte[]> _requests = new();
    private readonly Dictionary<int, (string Path, bool Write)> _handles = new();
    private int _nextHandle = 100;
    private TcpClient? _client;

    /// <summary>Stream files: data and CCSID tag.</summary>
    public Dictionary<string, FakeFile> Files { get; } = new(StringComparer.Ordinal);

    /// <summary>Directories (the root always exists).</summary>
    public HashSet<string> Directories { get; } = new(StringComparer.Ordinal) { "/" };

    /// <summary>Largest write block the server accepts (exchange attributes reply).</summary>
    public uint MaxDataBlockSize { get; set; } = 0xFFFFFFFF;

    /// <summary>Bytes of data per chained read reply.</summary>
    public int ReadChunkSize { get; set; } = 1000;

    /// <summary>Owner name returned for open files.</summary>
    public string Owner { get; set; } = "TESTUSER";

    /// <summary>Return code to answer the next open with, instead of opening.</summary>
    public int? FailNextOpen { get; set; }

    public static readonly DateTimeOffset Created = new(2024, 1, 2, 3, 4, 5, TimeSpan.Zero);
    public static readonly DateTimeOffset Modified = new(2024, 6, 7, 8, 9, 10, TimeSpan.Zero);

    public FakeIfsServer()
    {
        _listener.Start();
        _serveTask = Task.Run(ServeAsync);
    }

    public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

    public List<byte[]> Requests { get { lock (_gate) return _requests.ToList(); } }

    public List<ushort> RequestIds => Requests.Select(r => BinaryPrimitives.ReadUInt16BigEndian(r.AsSpan(18, 2))).ToList();

    public int OpenHandles { get { lock (_gate) return _handles.Count; } }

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
                foreach (var reply in Respond(packet))
                    await stream.WriteAsync(reply);
            }
        }
        catch (Exception) when (!_listener.Server.IsBound) { }
        catch (IOException) { }
        catch (ObjectDisposedException) { }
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

    // ---------------------------------------------------------------------------------
    // Request handling
    // ---------------------------------------------------------------------------------

    private static int U16(byte[] p, int at) => BinaryPrimitives.ReadUInt16BigEndian(p.AsSpan(at, 2));
    private static int I32(byte[] p, int at) => BinaryPrimitives.ReadInt32BigEndian(p.AsSpan(at, 4));
    private static long I64(byte[] p, int at) => BinaryPrimitives.ReadInt64BigEndian(p.AsSpan(at, 8));

    /// <summary>The body of the first LL/CP block with that code point after the template.</summary>
    public static byte[]? Block(byte[] p, int codePoint)
    {
        int at = 20 + U16(p, 16);
        while (at + 6 <= p.Length)
        {
            int ll = I32(p, at);
            if (U16(p, at + 4) == codePoint) return p.AsSpan(at + 6, ll - 6).ToArray();
            at += ll;
        }
        return null;
    }

    private static string Name(byte[] p, int codePoint) => System.Text.Encoding.BigEndianUnicode.GetString(Block(p, codePoint)!);

    private static string Parent(string path)
    {
        int slash = path.LastIndexOf('/');
        return slash <= 0 ? "/" : path[..slash];
    }

    private bool Exists(string path) => Files.ContainsKey(path) || Directories.Contains(path);

    private IEnumerable<byte[]> Respond(byte[] p)
    {
        lock (_gate) return RespondLocked(p);
    }

    private List<byte[]> RespondLocked(byte[] p)
    {
        int id = U16(p, 18);
        switch (id)
        {
            case IfsExecutor.ExchangeAttributesRequestId:
            {
                var r = Packet(38, 18, IfsExecutor.ExchangeAttributesReplyId);
                W16(r, 22, 16);
                W16(r, 24, 6);
                W32(r, 26, MaxDataBlockSize);
                W32(r, 30, 8);
                W16(r, 34, 0x000A);
                W16(r, 36, 1200);
                return [r];
            }
            case IfsExecutor.OpenRequestId:
                return [Open(p)];
            case IfsExecutor.ReadRequestId:
                return Read(p);
            case IfsExecutor.WriteRequestId:
            {
                int handle = I32(p, 22);
                long offset = I64(p, 46);
                var data = Block(p, 0x0020)!;
                if (!_handles.TryGetValue(handle, out var h)) return [ReturnCode(6)];
                if (!h.Write) return [ReturnCode(5)];
                var file = Files[h.Path];
                if (file.Data.Length < offset + data.Length)
                {
                    var bigger = new byte[offset + data.Length];
                    file.Data.CopyTo(bigger, 0);
                    file.Data = bigger;
                }
                data.CopyTo(file.Data, (int)offset);
                var r = Packet(32, 12, IfsExecutor.WriteReplyId);
                return [r];
            }
            case IfsExecutor.CloseRequestId:
            {
                bool ok = _handles.Remove(I32(p, 22));
                var r = Packet(24, 4, IfsExecutor.CloseReplyId);
                W16(r, 22, ok ? 0 : 6);
                return [r];
            }
            case IfsExecutor.CommitRequestId:
                return [ReturnCode(_handles.ContainsKey(I32(p, 22)) ? 0 : 6)];
            case IfsExecutor.ChangeAttributesRequestId:
            {
                if (!_handles.TryGetValue(I32(p, 22), out var h)) return [ReturnCode(6)];
                var file = Files[h.Path];
                var resized = new byte[I64(p, 68)];
                Array.Copy(file.Data, resized, Math.Min(file.Data.Length, resized.Length));
                file.Data = resized;
                return [ReturnCode(0)];
            }
            case IfsExecutor.ListAttributesRequestId:
                return ListAttributes(p);
            case IfsExecutor.CreateDirectoryRequestId:
            {
                string path = Name(p, 0x0001);
                if (Exists(path)) return [ReturnCode(4)];
                if (!Directories.Contains(Parent(path))) return [ReturnCode(3)];
                Directories.Add(path);
                return [ReturnCode(0)];
            }
            case IfsExecutor.DeleteFileRequestId:
            {
                string path = Name(p, 0x0002);
                if (_handles.Values.Any(h => h.Path == path)) return [ReturnCode(32)];
                return [ReturnCode(Files.Remove(path) ? 0 : 2)];
            }
            case IfsExecutor.DeleteDirectoryRequestId:
            {
                string path = Name(p, 0x0001);
                if (!Directories.Contains(path)) return [ReturnCode(2)];
                if (Files.Keys.Concat(Directories).Any(k => k != path && Parent(k) == path)) return [ReturnCode(9)];
                Directories.Remove(path);
                return [ReturnCode(0)];
            }
            case IfsExecutor.RenameRequestId:
            {
                string source = Name(p, 0x0003), target = Name(p, 0x0004);
                bool replace = U16(p, 34) == 1;
                if (!Exists(source)) return [ReturnCode(2)];
                if (Exists(target) && !replace) return [ReturnCode(4)];
                if (Files.Remove(source, out var f)) Files[target] = f;
                else
                {
                    foreach (var key in Files.Keys.Where(k => k.StartsWith(source + "/", StringComparison.Ordinal)).ToList())
                    {
                        Files[target + key[source.Length..]] = Files[key];
                        Files.Remove(key);
                    }
                    foreach (var dir in Directories.Where(k => k == source || k.StartsWith(source + "/", StringComparison.Ordinal)).ToList())
                    {
                        Directories.Remove(dir);
                        Directories.Add(target + dir[source.Length..]);
                    }
                }
                return [ReturnCode(0)];
            }
            default:
                return [ReturnCode(23)];
        }
    }

    private byte[] Open(byte[] p)
    {
        if (FailNextOpen is int rc)
        {
            FailNextOpen = null;
            return ReturnCode(rc);
        }
        string path = Name(p, 0x0002);
        int ccsid = U16(p, 28), access = U16(p, 30), option = U16(p, 36);
        bool exists = Files.TryGetValue(path, out var file);
        if (Directories.Contains(path)) return ReturnCode(5);
        int action = 1;
        if (exists)
        {
            if (option == IfsExecutor.OpenCreateFail) return ReturnCode(4);
            if (option is IfsExecutor.OpenCreateReplace or IfsExecutor.OpenFailReplace)
            {
                file!.Data = [];
                action = 3;
            }
        }
        else
        {
            if (option is IfsExecutor.OpenFailOpen or IfsExecutor.OpenFailReplace) return ReturnCode(2);
            if (!Directories.Contains(Parent(path))) return ReturnCode(3);
            file = new FakeFile([], ccsid);
            Files[path] = file;
            action = 2;
        }
        int handle = _nextHandle++;
        _handles[handle] = (path, (access & IfsExecutor.AccessWrite) != 0);

        var r = Packet(97, 77, IfsExecutor.OpenReplyId);
        W32(r, 22, (uint)handle);
        W16(r, 34, file!.Ccsid);
        W16(r, 36, action);
        WDate(r, 38, Created);
        WDate(r, 46, Modified);
        WDate(r, 54, Modified);
        W32(r, 62, (uint)Math.Min(file.Data.Length, uint.MaxValue));
        BinaryPrimitives.WriteInt64BigEndian(r.AsSpan(89, 8), file.Data.Length);
        return r;
    }

    private List<byte[]> Read(byte[] p)
    {
        if (!_handles.TryGetValue(I32(p, 22), out var h)) return [ReturnCode(6)];
        var data = Files[h.Path].Data;
        long offset = I64(p, 50);
        int want = I32(p, 34);
        if (offset >= data.Length) return [ReturnCode(22)];
        int n = (int)Math.Min(want, data.Length - offset);
        var replies = new List<byte[]>();
        for (int done = 0; done < n; done += ReadChunkSize)
        {
            int size = Math.Min(ReadChunkSize, n - done);
            var r = Packet(30 + size, 4, IfsExecutor.ReadReplyId);
            W32(r, 24, (uint)(size + 6));
            W16(r, 28, 0x0020);
            Array.Copy(data, offset + done, r, 30, size);
            replies.Add(r);
        }
        for (int i = 0; i < replies.Count - 1; i++) W16(replies[i], 20, 1);
        return replies;
    }

    private List<byte[]> ListAttributes(byte[] p)
    {
        int handle = I32(p, 22);
        if (handle != 0)
        {
            if (!_handles.TryGetValue(handle, out var h)) return [ReturnCode(6)];
            string name = h.Path[(h.Path.LastIndexOf('/') + 1)..];
            var file = Files[h.Path];
            var oa1 = new byte[234];
            var owner = SharpSeries.Encoding.CcsidConverter.GetBytes(37, Owner.PadRight(10));
            owner.CopyTo(oa1, 224);
            var oa2 = new byte[136];
            BinaryPrimitives.WriteUInt16BigEndian(oa2.AsSpan(134, 2), (ushort)file.Ccsid);
            return [Entry(name, file.Data.Length, isDirectory: false, 1, oa1, oa2)];
        }

        string path = Name(p, 0x0002);
        int max = U16(p, 34);
        var restartId = Block(p, 0x000E);
        var restartName = Block(p, 0x0007);
        string dir = Parent(path), pattern = path[(path.LastIndexOf('/') + 1)..];

        if (path == "/")
            return [Entry("/", 0, true, 1), ReturnCode(18)];
        if (!Directories.Contains(dir)) return [ReturnCode(3)];

        var names = Files.Keys.Concat(Directories)
            .Where(k => k != "/" && Parent(k) == dir)
            .Select(k => k[(k.LastIndexOf('/') + 1)..])
            .Where(n => Matches(n, pattern))
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToList();
        if (pattern.IndexOfAny(['*', '?']) >= 0) names.InsertRange(0, [".", ".."]);
        if (names.Count == 0) return [ReturnCode(2)];

        int start = 0;
        if (restartId != null) start = BinaryPrimitives.ReadInt32BigEndian(restartId);
        else if (restartName != null) start = names.IndexOf(System.Text.Encoding.BigEndianUnicode.GetString(restartName)) + 1;
        var replies = new List<byte[]>();
        for (int i = start; i < names.Count && (max == 0xFFFF || replies.Count < max); i++)
        {
            string full = dir == "/" ? "/" + names[i] : dir + "/" + names[i];
            bool isDir = names[i] is "." or ".." || Directories.Contains(full);
            long size = Files.TryGetValue(full, out var f) ? f.Data.Length : 0;
            replies.Add(Entry(names[i], size, isDir, i + 1));
        }
        foreach (var r in replies) W16(r, 20, 1);
        replies.Add(ReturnCode(18));
        return replies;
    }

    private static bool Matches(string name, string pattern)
        => System.Text.RegularExpressions.Regex.IsMatch(name,
            "^" + System.Text.RegularExpressions.Regex.Escape(pattern).Replace("\\*", ".*").Replace("\\?", ".") + "$");

    private static byte[] Entry(string name, long size, bool isDirectory, int restartId, byte[]? oa1 = null, byte[]? oa2 = null)
    {
        byte[] nameBytes = System.Text.Encoding.BigEndianUnicode.GetBytes(name);
        int length = 92 + 6 + nameBytes.Length + (oa1 == null ? 0 : 6 + oa1.Length) + (oa2 == null ? 0 : 6 + oa2.Length);
        var r = Packet(length, 72, IfsExecutor.ListAttributesReplyId);
        WDate(r, 22, Created);
        WDate(r, 30, Modified);
        WDate(r, 38, Modified);
        W32(r, 46, (uint)Math.Min(size, uint.MaxValue));
        W32(r, 50, isDirectory ? 0x10u : 0x20u);
        W16(r, 54, isDirectory ? 2 : 1);
        W16(r, 73, 1200);
        W32(r, 77, (uint)restartId);
        BinaryPrimitives.WriteInt64BigEndian(r.AsSpan(81, 8), size);
        int at = 92;
        foreach (var (cp, body) in new[] { (0x0002, nameBytes), (0x0010, oa1), (0x000F, oa2) })
        {
            if (body == null) continue;
            W32(r, at, (uint)(body.Length + 6));
            W16(r, at + 4, cp);
            body.CopyTo(r, at + 6);
            at += body.Length + 6;
        }
        return r;
    }

    public static byte[] ReturnCode(int rc)
    {
        var r = Packet(24, 4, IfsExecutor.ReturnCodeReplyId);
        W16(r, 22, rc);
        return r;
    }

    private static byte[] Packet(int length, int template, ushort replyId)
    {
        var r = new byte[length];
        HostServerSessionBase.WriteHostServerEnvelope(r, IfsExecutor.FileServerId, (uint)length, (ushort)template, replyId, 0);
        return r;
    }

    private static void W16(byte[] r, int at, int v) => BinaryPrimitives.WriteUInt16BigEndian(r.AsSpan(at, 2), (ushort)v);
    private static void W32(byte[] r, int at, uint v) => BinaryPrimitives.WriteUInt32BigEndian(r.AsSpan(at, 4), v);

    private static void WDate(byte[] r, int at, DateTimeOffset d)
    {
        W32(r, at, (uint)d.ToUnixTimeSeconds());
        W32(r, at + 4, 0);
    }

    public void Dispose()
    {
        _listener.Stop();
        _client?.Dispose();
        try { _serveTask.Wait(TimeSpan.FromSeconds(2)); } catch { }
    }
}

internal sealed class FakeFile(byte[] data, int ccsid)
{
    public byte[] Data { get; set; } = data;
    public int Ccsid { get; } = ccsid;
}

/// <summary>A file server session that skips the port mapper and sign-on.</summary>
internal sealed class TestIfsSession : IfsConnectionManager
{
    /// <summary>Connects to the fake server and exchanges attributes.</summary>
    public static async Task<IfsConnection> AttachAsync(FakeIfsServer server)
    {
        var session = new TestIfsSession();
        session._stream = new HostServerStream();
        await session._stream.ConnectAsync("127.0.0.1", server.Port);
        await session.ExchangeAttributesAsync();
        return new IfsConnection(session);
    }
}
