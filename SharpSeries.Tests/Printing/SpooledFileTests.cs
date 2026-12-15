using System.Buffers.Binary;
using SharpSeries.HostServer;
using SharpSeries.Network;
using SharpSeries.Printing;
using SharpSeries.Tests.HostServer;
using static SharpSeries.Tests.HostServer.HostServerSessionBaseTests;

namespace SharpSeries.Tests.Printing;

public class SpooledFileTests
{
    // --- golden requests -----------------------------------------------------------

    [Fact]
    public void AttributeValues_AreEncodedWithEntryTableAndNullTerminatedStrings()
    {
        var data = NetworkPrintExecutor.EncodeAttributeValues(new Dictionary<int, object> { [0x69] = 7, [0x3E] = "ME" }, 37);
        var expected = Concat(
            new byte[] { 0x00, 0x02, 0x00, 0x0C },
            // 0x3E string, 3 bytes, value at 4 + 24 + 6 = 34
            new byte[] { 0x00, 0x3E, 0x00, 0x05, 0, 0, 0, 3, 0, 0, 0, 34 },
            // 0x69 four-byte, value at 37
            new byte[] { 0x00, 0x69, 0x00, 0x03, 0, 0, 0, 4, 0, 0, 0, 37 },
            Ebcdic("ME"), new byte[] { 0 },
            new byte[] { 0, 0, 0, 7 });
        Assert.Equal(Convert.ToHexString(expected), Convert.ToHexString(data));
    }

    [Fact]
    public void ListRequest_IsGolden()
    {
        var packet = NetworkPrintExecutor.BuildRequest(NetworkPrintExecutor.ObjectSpooledFile, NetworkPrintExecutor.ActionList, 5,
            (NetworkPrintExecutor.CpAttributeList, NetworkPrintExecutor.EncodeAttributeList(new[] { 0x69, 0x68 })),
            (NetworkPrintExecutor.CpSelection, NetworkPrintExecutor.EncodeAttributeValues(new Dictionary<int, object> { [0x3E] = "*CURRENT" }, 37)));
        var selection = Concat(new byte[] { 0, 1, 0, 12, 0, 0x3E, 0, 5, 0, 0, 0, 9, 0, 0, 0, 22 }, Ebcdic("*CURRENT"), new byte[] { 0 });
        var expected = Concat(
            new byte[] { 0, 0, 0, 0 }, // length, patched below
            new byte[] { 0, 0, 0xE0, 0x03, 0, 0, 0, 0, 0, 0, 0, 5, 0, 12, 0, 1 },
            new byte[] { 0, 0x16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 },
            // selection (6) comes before the attribute list (7)
            new byte[] { 0, 0, 0, (byte)(6 + selection.Length), 0, 6 }, selection,
            new byte[] { 0, 0, 0, 14, 0, 7, 0, 2, 0, 2, 0, 0x68, 0, 0x69 });
        BinaryPrimitives.WriteInt32BigEndian(expected, expected.Length);
        Assert.Equal(Convert.ToHexString(expected), Convert.ToHexString(packet));
    }

    [Fact]
    public void AttributeValues_RoundTrip()
    {
        var data = NetworkPrintExecutor.EncodeAttributeValues(new Dictionary<int, object> { [0x68] = "QPRTLIBL", [0x69] = 3, [0x22] = "1261214" }, 37);
        var back = NetworkPrintExecutor.DecodeAttributeValues(data, 37);
        Assert.Equal("QPRTLIBL", back[0x68]);
        Assert.Equal(3, back[0x69]);
        Assert.Equal("1261214", back[0x22]);
    }

    [Fact]
    public void CreationDate_IsParsedFromCyymmdd()
    {
        Assert.Equal(new DateTime(2026, 12, 14, 15, 16, 17), SpooledFileInfo.ParseDateTime("1261214", "151617"));
        Assert.Equal(new DateTime(1999, 1, 2), SpooledFileInfo.ParseDateTime("0990102", null));
        Assert.Null(SpooledFileInfo.ParseDateTime("12612", "151617"));
    }

    // --- fake server flows -----------------------------------------------------------

    private static byte[] Reply(ushort objectType, int rc, bool more, params (ushort Id, byte[] Data)[] cps)
    {
        var packet = NetworkPrintExecutor.BuildRequest((ushort)(objectType | 0x8000), 0, 0, cps);
        if (more) BinaryPrimitives.WriteUInt32BigEndian(packet.AsSpan(22), 0x80000000);
        BinaryPrimitives.WriteUInt16BigEndian(packet.AsSpan(26), (ushort)rc);
        return packet;
    }

    private static byte[] Attrs(Dictionary<int, object> a) => NetworkPrintExecutor.EncodeAttributeValues(a, 37);

    private static ushort Action(byte[] request) => BinaryPrimitives.ReadUInt16BigEndian(request.AsSpan(20));

    private static async Task<SpooledFileConnection> AttachAsync(ScriptedServer server)
    {
        var session = new NetworkPrintConnectionManager();
        var stream = new HostServerStream();
        await stream.ConnectAsync("127.0.0.1", server.Port);
        session.AttachForTest(stream);
        var c = new SpooledFileConnection("Pooling=false");
        c.Attach(session);
        return c;
    }

    private static (ushort, byte[]) Entry(string name, int number, string status) =>
        (NetworkPrintExecutor.CpSpooledFileId, Attrs(new()
        {
            [0x68] = name, [0x69] = number, [0x3B] = "QZDASOINIT", [0x3E] = "ME", [0x3C] = "123456",
            [0xFB] = "SYS1", [0x22] = "1261214", [0x6E] = "101112",
        }));

    [Fact]
    public async Task List_ReadsEveryReplyUntilTheLastFlag()
    {
        using var server = new ScriptedServer(req => Action(req) == NetworkPrintExecutor.ActionList
            ? new[]
            {
                Reply(1, 0, true, Entry("QPRTLIBL", 1, "*READY"), (NetworkPrintExecutor.CpAttributeValue, Attrs(new() { [0x6A] = "*READY", [0x6F] = 2, [0x4A] = "QPRINT", [0x49] = "QUSRSYS", [0x74] = "TAG" }))),
                Reply(1, 0, false, Entry("QSYSPRT", 2, "*HELD"), (NetworkPrintExecutor.CpAttributeValue, Attrs(new() { [0x6A] = "*HELD", [0x6F] = 1 }))),
            }
            : Array.Empty<byte[]>());
        using var c = await AttachAsync(server);

        var files = await c.ListAsync(new SpooledFileFilter { User = "*current", UserData = "TAG" });

        Assert.Equal(2, files.Count);
        var f = files[0];
        Assert.Equal("QPRTLIBL", f.Name);
        Assert.Equal(1, f.Number);
        Assert.Equal("QZDASOINIT", f.JobName);
        Assert.Equal("ME", f.JobUser);
        Assert.Equal("123456", f.JobNumber);
        Assert.Equal("*READY", f.Status);
        Assert.Equal(2, f.Pages);
        Assert.Equal("QPRINT", f.OutputQueue);
        Assert.Equal("QUSRSYS", f.OutputQueueLibrary);
        Assert.Equal("TAG", f.UserData);
        Assert.Equal(new DateTime(2026, 12, 14, 10, 11, 12), f.CreatedAt);
        Assert.Equal("*HELD", files[1].Status);

        var selection = NetworkPrintExecutor.ParseReply(server.Requests[0]).Get(NetworkPrintExecutor.CpSelection)!;
        var sel = NetworkPrintExecutor.DecodeAttributeValues(selection, 37);
        Assert.Equal("*CURRENT", sel[0x3E]);
        Assert.Equal("TAG", sel[0x74]);
    }

    [Fact]
    public async Task List_EmptyListReturnCode_GivesNoFiles()
    {
        using var server = new ScriptedServer(_ => new[] { Reply(1, NetworkPrintExecutor.RcEmptyList, false) });
        using var c = await AttachAsync(server);
        Assert.Empty(await c.ListAsync());
    }

    [Fact]
    public async Task Delete_SendsTheIdAndReportsCpfMessages()
    {
        using var server = new ScriptedServer(_ => new[]
        {
            Reply(1, NetworkPrintExecutor.RcCpfMessage, false, (NetworkPrintExecutor.CpAttributeValue, Attrs(new() { [0x93] = "CPF3303", [0x80] = "File QPRTLIBL not found in job." }))),
        });
        using var c = await AttachAsync(server);
        var file = new SpooledFileInfo("QPRTLIBL", 4, "QZDASOINIT", "QUSER", "123456");

        var ex = await Assert.ThrowsAsync<SpooledFileException>(() => c.DeleteAsync(file));

        Assert.Equal("CPF3303", ex.MessageId);
        Assert.Equal(9, ex.ReturnCode);
        Assert.Contains("not found", ex.Message);
        var request = server.Requests[0];
        Assert.Equal(NetworkPrintExecutor.ActionDelete, Action(request));
        var id = NetworkPrintExecutor.DecodeAttributeValues(NetworkPrintExecutor.ParseReply(request).Get(NetworkPrintExecutor.CpSpooledFileId)!, 37);
        Assert.Equal("QPRTLIBL", id[0x68]);
        Assert.Equal(4, id[0x69]);
        Assert.Equal("123456", id[0x3C]);
    }

    [Fact]
    public async Task HoldAndRelease_SendTheirActions()
    {
        using var server = new ScriptedServer(_ => new[] { Reply(1, 0, false) });
        using var c = await AttachAsync(server);
        var file = new SpooledFileInfo("QPRTLIBL", 4, "QZDASOINIT", "QUSER", "123456");
        await c.HoldAsync(file);
        await c.ReleaseAsync(file);
        Assert.Equal(new[] { NetworkPrintExecutor.ActionHold, NetworkPrintExecutor.ActionRelease }, server.Requests.Select(Action));
        var hold = NetworkPrintExecutor.DecodeAttributeValues(NetworkPrintExecutor.ParseReply(server.Requests[0]).Get(NetworkPrintExecutor.CpAttributeValue)!, 37);
        Assert.Equal("*IMMED", hold[0x9E]);
    }

    [Fact]
    public async Task Read_StreamsBlocksUntilEofThenClosesTheHandle()
    {
        var handle = new byte[] { 0, 0, 0, 0x2A };
        int reads = 0;
        using var server = new ScriptedServer(req => Action(req) switch
        {
            NetworkPrintExecutor.ActionOpen => new[] { Reply(1, 0, false, (NetworkPrintExecutor.CpSpooledFileHandle, handle)) },
            NetworkPrintExecutor.ActionRead => new[]
            {
                ++reads switch
                {
                    1 => Reply(1, 0, false, (NetworkPrintExecutor.CpData, Ebcdic("HELLO"))),
                    2 => Reply(1, NetworkPrintExecutor.RcReadIncomplete, false, (NetworkPrintExecutor.CpData, new byte[] { 0x15 })),
                    _ => Reply(1, NetworkPrintExecutor.RcReadEof, false),
                },
            },
            _ => new[] { Reply(1, 0, false) },
        });
        using var c = await AttachAsync(server);

        var bytes = await c.ReadAllBytesAsync(new SpooledFileInfo("QPRTLIBL", 1, "J", "U", "000001"));

        Assert.Equal(Convert.ToHexString(Concat(Ebcdic("HELLO"), new byte[] { 0x15 })), Convert.ToHexString(bytes));
        var actions = server.Requests.Select(Action).ToList();
        Assert.Equal(NetworkPrintExecutor.ActionOpen, actions[0]);
        Assert.Equal(NetworkPrintExecutor.ActionClose, actions[^1]);
        Assert.Equal(handle, NetworkPrintExecutor.ParseReply(server.Requests[^1]).Get(NetworkPrintExecutor.CpSpooledFileHandle));
        var open = NetworkPrintExecutor.DecodeAttributeValues(NetworkPrintExecutor.ParseReply(server.Requests[0]).Get(NetworkPrintExecutor.CpSelection)!, 37);
        Assert.Equal("*YES", open[0xB8]);
    }

    // --- SCS -----------------------------------------------------------------------

    [Fact]
    public void Scs_ControlsAreInterpretedAndStripped()
    {
        var scs = Concat(
            new byte[] { 0x2B, 0xD2, 0x04, 0x29, 0x00, 0x00 },      // CSP: set something, 6 bytes
            new byte[] { 0x34, 0xC4, 0x02 },                        // go to line 2
            new byte[] { 0x34, 0xC0, 0x03 }, Ebcdic("ABC"),          // column 3
            new byte[] { 0x15 }, Ebcdic("DEF"),
            new byte[] { 0x0D }, Ebcdic("X"),                        // overprint column 1
            new byte[] { 0x0C }, Ebcdic("PAGE2"), new byte[] { 0x15 });

        var pages = SpooledFiles.ScsToPages(scs);

        Assert.Equal(2, pages.Count);
        Assert.Equal(new[] { "", "  ABC", "XEF" }, pages[0]);
        Assert.Equal(new[] { "PAGE2" }, pages[1]);
        Assert.Equal(new[] { "", "  ABC", "XEF", "PAGE2" }, SpooledFiles.ScsToLines(scs));
    }

    [Fact]
    public void Scs_LeadingFormFeedDoesNotMakeAnEmptyPage()
    {
        var scs = Concat(new byte[] { 0x0C }, Ebcdic("ONE"), new byte[] { 0x15, 0x05 }, Ebcdic("TWO"));
        var pages = SpooledFiles.ScsToPages(scs);
        Assert.Single(pages);
        Assert.Equal(new[] { "ONE", " TWO" }, pages[0]);
    }
}
