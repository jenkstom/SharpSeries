using System.Buffers.Binary;
using SharpSeries.HostServer;
using SharpSeries.Ifs;
using Xunit;

namespace SharpSeries.Tests.HostServer;

/// <summary>End-to-end tests of <see cref="IfsFileSystem"/> against <see cref="FakeIfsServer"/>.</summary>
public class IfsFlowTests
{
    private static async Task<(FakeIfsServer Server, IfsConnection Connection, IfsFileSystem Fs)> StartAsync()
    {
        var server = new FakeIfsServer();
        server.Directories.Add("/home");
        var connection = await TestIfsSession.AttachAsync(server);
        return (server, connection, new IfsFileSystem(connection));
    }

    [Fact]
    public async Task ExchangeAttributesRecordsServerAnswer()
    {
        var (server, connection, _) = await StartAsync();
        using (server)
        using (connection)
        {
            Assert.Equal(16, connection.DatastreamLevel);
            Assert.Equal(IfsExecutor.ExchangeAttributesRequestId, server.RequestIds[0]);
        }
    }

    [Fact]
    public async Task WriteAndReadBytesRoundTrip()
    {
        var (server, connection, fs) = await StartAsync();
        using (server)
        using (connection)
        {
            var data = Enumerable.Range(0, 5000).Select(i => (byte)i).ToArray();
            await fs.WriteAllBytesAsync("/home/a.bin", data);

            Assert.Equal(data, server.Files["/home/a.bin"].Data);
            Assert.Equal(65535, server.Files["/home/a.bin"].Ccsid);
            Assert.Equal(data, await fs.ReadAllBytesAsync("/home/a.bin")); // read arrives in 5 chained replies
            Assert.Equal(0, server.OpenHandles);
        }
    }

    [Fact]
    public async Task TextIsTaggedAndDecodedWithItsCcsid()
    {
        var (server, connection, fs) = await StartAsync();
        using (server)
        using (connection)
        {
            fs.WriteAllText("/home/t.txt", "héllo wörld");
            Assert.Equal(1208, server.Files["/home/t.txt"].Ccsid);
            Assert.Equal("héllo wörld"u8.ToArray(), server.Files["/home/t.txt"].Data);
            Assert.Equal("héllo wörld", fs.ReadAllText("/home/t.txt"));

            await fs.WriteAllTextAsync("/home/e.txt", "ABC", 37);
            Assert.Equal(new byte[] { 0xC1, 0xC2, 0xC3 }, server.Files["/home/e.txt"].Data);
            Assert.Equal("ABC", await fs.ReadAllTextAsync("/home/e.txt"));
        }
    }

    [Fact]
    public async Task LargeWritesAreSplitIntoChainedBlocks()
    {
        var server = new FakeIfsServer { MaxDataBlockSize = 2048 };
        server.Directories.Add("/home");
        using (server)
        await using (var connection = await TestIfsSession.AttachAsync(server))
        {
            var fs = new IfsFileSystem(connection);
            var data = new byte[5000];
            new Random(1).NextBytes(data);
            await fs.WriteAllBytesAsync("/home/big", data);

            var writes = server.Requests.Where(r => BinaryPrimitives.ReadUInt16BigEndian(r.AsSpan(18)) == IfsExecutor.WriteRequestId).ToList();
            Assert.Equal(3, writes.Count);
            Assert.Equal(new[] { 1, 1, 0 }, writes.Select(w => (int)BinaryPrimitives.ReadUInt16BigEndian(w.AsSpan(20))));
            Assert.Equal(new long[] { 0, 2048, 4096 }, writes.Select(w => BinaryPrimitives.ReadInt64BigEndian(w.AsSpan(46))));
            Assert.Equal(data, server.Files["/home/big"].Data);
        }
    }

    [Fact]
    public async Task StreamSeeksReadsWritesAndAppends()
    {
        var (server, connection, fs) = await StartAsync();
        using (server)
        using (connection)
        {
            await using (var s = await fs.CreateAsync("/home/s"))
            {
                Assert.True(s.CanRead && s.CanWrite && s.CanSeek);
                await s.WriteAsync("0123456789"u8.ToArray());
                Assert.Equal(10, s.Length);
                s.Seek(2, SeekOrigin.Begin);
                var buf = new byte[3];
                Assert.Equal(3, await s.ReadAsync(buf));
                Assert.Equal("234"u8.ToArray(), buf);
                s.Position = 8;
                s.Write("XY"u8);
                s.Seek(-1, SeekOrigin.End);
                Assert.Equal('Y', s.ReadByte());
                Assert.Equal(-1, s.ReadByte());
                await s.FlushAsync();
                s.SetLength(4);
                Assert.Equal(4, s.Length);
            }
            Assert.Equal("0123"u8.ToArray(), server.Files["/home/s"].Data);

            await using (var a = await fs.AppendAsync("/home/s"))
            {
                Assert.False(a.CanRead);
                Assert.Equal(4, a.Position);
                Assert.Throws<IOException>(() => a.Seek(0, SeekOrigin.Begin));
                await a.WriteAsync("45"u8.ToArray());
            }
            Assert.Equal("012345"u8.ToArray(), fs.ReadAllBytes("/home/s"));

            using (var r = fs.OpenRead("/home/s"))
            {
                Assert.False(r.CanWrite);
                Assert.Throws<NotSupportedException>(() => r.Write("x"u8));
                using var copy = new MemoryStream();
                r.CopyTo(copy);
                Assert.Equal("012345"u8.ToArray(), copy.ToArray());
            }
            Assert.Equal(0, server.OpenHandles);
        }
    }

    [Fact]
    public async Task OpenModesMapToServerOptions()
    {
        var (server, connection, fs) = await StartAsync();
        using (server)
        using (connection)
        {
            await fs.WriteAllBytesAsync("/home/f", [1, 2, 3]);
            var ex = await Assert.ThrowsAsync<IfsException>(() => fs.OpenAsync("/home/f", FileMode.CreateNew));
            Assert.Equal(IfsError.AlreadyExists, ex.Error);

            ex = await Assert.ThrowsAsync<IfsException>(() => fs.OpenAsync("/home/missing", FileMode.Open, FileAccess.Read));
            Assert.True(ex.IsNotFound);
            Assert.Equal("/home/missing", ex.Path);

            await using (var s = await fs.OpenAsync("/home/f", FileMode.Truncate, FileAccess.Write, FileShare.None))
                Assert.Equal(0, s.Length);

            var open = server.Requests.Where(r => BinaryPrimitives.ReadUInt16BigEndian(r.AsSpan(18)) == IfsExecutor.OpenRequestId).Last();
            Assert.Equal(IfsExecutor.AccessWrite, BinaryPrimitives.ReadUInt16BigEndian(open.AsSpan(30)));
            Assert.Equal(IfsExecutor.DenyReadersAndWriters, BinaryPrimitives.ReadUInt16BigEndian(open.AsSpan(32)));
            Assert.Equal(IfsExecutor.OpenFailReplace, BinaryPrimitives.ReadUInt16BigEndian(open.AsSpan(36)));

            await Assert.ThrowsAsync<ArgumentException>(() => fs.OpenAsync("/home/f", FileMode.Append, FileAccess.ReadWrite));
            await Assert.ThrowsAsync<ArgumentException>(() => fs.OpenAsync("/home/f", FileMode.Truncate, FileAccess.Read));
        }
    }

    [Fact]
    public async Task ServerErrorLeavesSessionUsable()
    {
        var (server, connection, fs) = await StartAsync();
        using (server)
        using (connection)
        {
            server.FailNextOpen = 32;
            var ex = await Assert.ThrowsAsync<IfsException>(() => fs.ReadAllBytesAsync("/home/x"));
            Assert.Equal(IfsError.SharingViolation, ex.Error);
            Assert.True(ex.IsInUse);

            await fs.WriteAllBytesAsync("/home/x", [9]);
            Assert.Equal(new byte[] { 9 }, await fs.ReadAllBytesAsync("/home/x"));
        }
    }

    [Fact]
    public async Task DirectoriesCreateListRenameDelete()
    {
        var (server, connection, fs) = await StartAsync();
        using (server)
        using (connection)
        {
            await fs.CreateDirectoryAsync("/home/d/");
            Assert.True(await fs.ExistsAsync("/home/d"));
            Assert.Empty(await fs.ListDirectoryAsync("/home/d"));

            await fs.CreateDirectoryAsync("/home/d/sub");
            await fs.WriteAllBytesAsync("/home/d/b.txt", new byte[7]);
            await fs.WriteAllBytesAsync("/home/d/a.dat", new byte[3]);

            var all = await fs.ListDirectoryAsync("/home/d");
            Assert.Equal(new[] { "a.dat", "b.txt", "sub" }, all.Select(e => e.Name));
            Assert.Equal("/home/d/b.txt", all[1].Path);
            Assert.Equal(7, all[1].Length);
            Assert.True(all[2].IsDirectory);
            Assert.False(all[2].IsFile);
            Assert.True(all[0].IsFile);
            Assert.Equal(FakeIfsServer.Modified, all[0].Modified);

            Assert.Equal(new[] { "b.txt" }, fs.ListDirectory("/home/d", "*.txt").Select(e => e.Name));
            Assert.Empty(await fs.ListDirectoryAsync("/home/d", "*.none"));

            await fs.RenameAsync("/home/d/b.txt", "/home/d/c.txt");
            Assert.False(fs.Exists("/home/d/b.txt"));
            var ex = await Assert.ThrowsAsync<IfsException>(() => fs.RenameAsync("/home/d/c.txt", "/home/d/a.dat"));
            Assert.Equal(IfsError.AlreadyExists, ex.Error);
            await fs.RenameAsync("/home/d/c.txt", "/home/d/a.dat", replace: true);

            ex = await Assert.ThrowsAsync<IfsException>(() => fs.DeleteDirectoryAsync("/home/d"));
            Assert.Equal(IfsError.DirectoryNotEmpty, ex.Error);
            await fs.DeleteDirectoryAsync("/home/d", recursive: true);
            Assert.False(await fs.ExistsAsync("/home/d"));
            Assert.Single(server.Directories, "/home");
            Assert.Empty(server.Files);
        }
    }

    [Fact]
    public async Task ListingPagesContinueByRestartId()
    {
        var (server, connection, fs) = await StartAsync();
        using (server)
        using (connection)
        {
            server.Directories.Add("/home/many");
            for (int i = 0; i < 25; i++) server.Files[$"/home/many/f{i:D2}"] = new FakeFile([], 37);
            fs.ListPageSize = 10;

            var names = new List<string>();
            await foreach (var e in fs.EnumerateDirectoryAsync("/home/many", "f*"))
                names.Add(e.Name);
            Assert.Equal(Enumerable.Range(0, 25).Select(i => $"f{i:D2}"), names);

            var lists = server.Requests.Where(r => BinaryPrimitives.ReadUInt16BigEndian(r.AsSpan(18)) == IfsExecutor.ListAttributesRequestId).ToList();
            Assert.Equal(4, lists.Count); // 10 + 10 + 7 (incl. "." and "..") + an empty last page
            Assert.Null(FakeIfsServer.Block(lists[0], 0x000E));
            Assert.Equal(new byte[] { 0, 0, 0, 10 }, FakeIfsServer.Block(lists[1], 0x000E));
        }
    }

    [Fact]
    public async Task ListingMissingDirectoryThrows()
    {
        var (server, connection, fs) = await StartAsync();
        using (server)
        using (connection)
        {
            var ex = await Assert.ThrowsAsync<IfsException>(() => fs.ListDirectoryAsync("/nope"));
            Assert.Equal(IfsError.PathNotFound, ex.Error);
            await fs.WriteAllBytesAsync("/home/file", [1]);
            ex = await Assert.ThrowsAsync<IfsException>(() => fs.ListDirectoryAsync("/home/file"));
            Assert.Equal(IfsError.InvalidRequest, ex.Error);
        }
    }

    [Fact]
    public async Task GetInfoReadsCcsidAndOwner()
    {
        var (server, connection, fs) = await StartAsync();
        using (server)
        using (connection)
        {
            fs.WriteAllText("/home/i.txt", "hello");
            var info = await fs.GetInfoAsync("/home/i.txt");
            Assert.Equal("i.txt", info.Name);
            Assert.Equal(5, info.Length);
            Assert.True(info.IsFile);
            Assert.Equal(1208, info.Ccsid);
            Assert.Equal("TESTUSER", info.Owner);
            Assert.Equal(FakeIfsServer.Created, info.Created);
            Assert.Equal(0, server.OpenHandles);

            var dir = fs.GetInfo("/home");
            Assert.True(dir.IsDirectory);
            Assert.Null(dir.Ccsid);

            var ex = await Assert.ThrowsAsync<IfsException>(() => fs.GetInfoAsync("/home/none"));
            Assert.Equal(IfsError.FileNotFound, ex.Error);
            Assert.False(await fs.ExistsAsync("/home/none"));
            Assert.False(await fs.ExistsAsync("/nodir/none"));
            Assert.True(await fs.ExistsAsync("/"));
        }
    }

    [Fact]
    public async Task DeleteFileErrors()
    {
        var (server, connection, fs) = await StartAsync();
        using (server)
        using (connection)
        {
            var ex = await Assert.ThrowsAsync<IfsException>(() => fs.DeleteFileAsync("/home/none"));
            Assert.Equal(IfsError.FileNotFound, ex.Error);

            await fs.WriteAllBytesAsync("/home/busy", [1]);
            await using (await fs.OpenReadAsync("/home/busy"))
            {
                ex = await Assert.ThrowsAsync<IfsException>(() => fs.DeleteFileAsync("/home/busy"));
                Assert.True(ex.IsInUse);
            }
            fs.DeleteFile("/home/busy");
            Assert.Empty(server.Files);
        }
    }

    [Fact]
    public async Task StreamIsUnusableAfterConnectionCloses()
    {
        var (server, connection, fs) = await StartAsync();
        using (server)
        {
            var s = await fs.CreateAsync("/home/z");
            connection.Close();
            await Assert.ThrowsAsync<InvalidOperationException>(() => s.WriteAsync(new byte[1]).AsTask());
            s.Dispose(); // does not throw
            Assert.Throws<InvalidOperationException>(() => fs.Exists("/home/z"));
        }
    }

    [Fact]
    public async Task CancelledRequestDropsTheSession()
    {
        var (server, connection, fs) = await StartAsync();
        using (server)
        using (connection)
        {
            using var cts = new CancellationTokenSource();
            cts.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => fs.ExistsAsync("/home", cts.Token));
        }
    }
}
