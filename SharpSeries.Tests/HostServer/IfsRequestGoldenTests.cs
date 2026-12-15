using System.Buffers.Binary;
using SharpSeries.HostServer;
using SharpSeries.Ifs;
using Xunit;
using static SharpSeries.Tests.HostServer.HostServerSessionBaseTests;

namespace SharpSeries.Tests.HostServer;

/// <summary>
/// Byte-level golden tests for file server requests, hand-derived from the JTOpen
/// layouts (IFSExchangeAttrReq, IFSOpenReq, IFSReadReq, IFSWriteReq, IFSListAttrsReq,
/// IFSCloseReq, IFSRenameReq), and tests of the reply parsers.
/// </summary>
public class IfsRequestGoldenTests
{
    private static byte[] Utf16(string s) => System.Text.Encoding.BigEndianUnicode.GetBytes(s);

    private static byte[] Header(int length, int template, int reqRep, uint correlation) => Concat(
        BigEndian32(length),
        new byte[] { 0x00, 0x00 },             // header ID
        new byte[] { 0xE0, 0x02 },             // file server
        new byte[] { 0x00, 0x00, 0x00, 0x00 }, // CS instance
        BigEndian32((int)correlation),
        BigEndian16(template),
        BigEndian16(reqRep));

    private static byte[] BigEndian16(int v) { var b = new byte[2]; BinaryPrimitives.WriteUInt16BigEndian(b, (ushort)v); return b; }
    private static byte[] BigEndian32(int v) { var b = new byte[4]; BinaryPrimitives.WriteInt32BigEndian(b, v); return b; }
    private static byte[] BigEndian64(long v) { var b = new byte[8]; BinaryPrimitives.WriteInt64BigEndian(b, v); return b; }

    [Fact]
    public void ExchangeAttributesAsksForLevel16GmtAndUnicodeNames()
    {
        byte[] expected = Concat(
            Header(42, 10, 0x0016, 1),
            new byte[] { 0x00, 0x00 },               // chain indicator
            new byte[] { 0x00, 0x10 },               // datastream level 16
            new byte[] { 0x00, 0x06 },               // GMT dates | PC pattern matching
            new byte[] { 0xFF, 0xFF, 0xFF, 0xFF },   // no data block limit
            new byte[] { 0x00, 0x00, 0x00, 0x0C },   // LL
            new byte[] { 0x00, 0x0A },               // CP: preferred CCSIDs
            new byte[] { 0x04, 0xB0, 0x34, 0xB0, 0xF2, 0x00 }); // 1200, 13488, 61952

        Assert.Equal(expected, IfsExecutor.BuildExchangeAttributes(16, 1));
    }

    [Fact]
    public void OpenAtLevel16CarriesLargeCreateSizeAndName()
    {
        byte[] name = Utf16("/a");
        byte[] expected = Concat(
            Header(74, 44, 0x0002, 7),
            new byte[] { 0x00, 0x00 },               // chain indicator
            new byte[] { 0x04, 0xB0 },               // name CCSID 1200
            new byte[] { 0x00, 0x00, 0x00, 0x01 },   // working directory handle
            new byte[] { 0x04, 0xB8 },               // data CCSID 1208
            new byte[] { 0x00, 0x02 },               // access: write
            new byte[] { 0x00, 0x02 },               // share: deny writers
            new byte[] { 0x00, 0x00 },               // no data conversion
            new byte[] { 0x00, 0x02 },               // create or replace
            new byte[4],                             // create size
            new byte[4],                             // fixed attributes
            new byte[] { 0x00, 0x01 },               // attribute list level
            new byte[4],                             // pre-read offset
            new byte[4],                             // pre-read length
            new byte[8],                             // large create size
            new byte[] { 0x00, 0x00, 0x00, 0x0A, 0x00, 0x02 }, name);

        Assert.Equal(expected, IfsExecutor.BuildOpen(name, 1200, 1208, IfsExecutor.AccessWrite, IfsExecutor.DenyWriters,
            IfsExecutor.OpenCreateReplace, 16, 7));
    }

    [Fact]
    public void OpenBelowLevel16HasShortTemplate()
    {
        var p = IfsExecutor.BuildOpen(Utf16("/a"), 1200, 37, 1, 0, 8, 2, 1);
        Assert.Equal(20 + 36 + 6 + 4, p.Length);
        Assert.Equal(36, BinaryPrimitives.ReadUInt16BigEndian(p.AsSpan(16)));
        Assert.Equal(0x0002, BinaryPrimitives.ReadUInt16BigEndian(p.AsSpan(60)));
    }

    [Fact]
    public void ReadAtLevel16UsesEightByteOffset()
    {
        byte[] expected = Concat(
            Header(58, 38, 0x0003, 3),
            new byte[] { 0x00, 0x00 },               // chain indicator
            BigEndian32(0x64),                       // handle 100
            new byte[4],                             // base offset
            new byte[4],                             // relative offset (short form unused)
            BigEndian32(4096),                       // bytes to read
            new byte[4],                             // pre-read length
            new byte[8],                             // large base offset
            BigEndian64(5_000_000_000));             // large relative offset

        Assert.Equal(expected, IfsExecutor.BuildRead(100, 5_000_000_000, 4096, 16, 3));
    }

    [Fact]
    public void WriteAtLevel16CarriesDataBlock()
    {
        byte[] expected = Concat(
            Header(63, 34, 0x0004, 4),
            new byte[] { 0x00, 0x00 },               // chain indicator
            BigEndian32(0x64),                       // handle
            new byte[4],                             // base offset
            new byte[4],                             // relative offset (short form unused)
            new byte[] { 0x00, 0x02 },               // data flags: no force
            new byte[] { 0xFF, 0xFF },               // data CCSID: no conversion
            new byte[8],                             // large base offset
            BigEndian64(0x1_0000_0000),              // large relative offset
            new byte[] { 0x00, 0x00, 0x00, 0x09, 0x00, 0x20 }, "abc"u8.ToArray());

        Assert.Equal(expected, IfsExecutor.BuildWrite(100, 0x1_0000_0000, "abc"u8, false, 16, 4));
    }

    [Fact]
    public void WriteChainIndicatorMarksMoreBlocks()
    {
        var p = IfsExecutor.BuildWrite(1, 0, "x"u8, true, 16, 1);
        IfsExecutor.SetChainIndicator(p, true);
        Assert.Equal(new byte[] { 0x00, 0x01 }, p[20..22]);
        Assert.Equal(new byte[] { 0x00, 0x03 }, p[34..36]); // force to storage
    }

    [Fact]
    public void ListAttributesByNameAsksForLongSizes()
    {
        byte[] name = Utf16("/d/*");
        byte[] expected = Concat(
            Header(54, 20, 0x000A, 5),
            new byte[] { 0x00, 0x00 },               // chain indicator
            new byte[4],                             // no file handle
            new byte[] { 0x04, 0xB0 },               // name CCSID
            new byte[] { 0x00, 0x00, 0x00, 0x01 },   // working directory handle
            new byte[] { 0x00, 0x00 },               // check authority: none
            new byte[] { 0x00, 0x80 },               // max get count 128
            new byte[] { 0x01, 0x01 },               // attribute list level: long file size
            new byte[] { 0x00, 0x00 },               // POSIX pattern matching
            new byte[] { 0x00, 0x00, 0x00, 0x0E, 0x00, 0x02 }, name);

        Assert.Equal(expected, IfsExecutor.BuildListAttributes(name, 1200, 128, null, false, true, 5));
    }

    [Fact]
    public void ListAttributesRestartsByIdOrName()
    {
        byte[] name = Utf16("/d/*");
        var byId = IfsExecutor.BuildListAttributes(name, 1200, 128, [0, 0, 0, 5], false, true, 1);
        Assert.Equal(64, byId.Length);
        Assert.Equal(new byte[] { 0x00, 0x00, 0x00, 0x0A, 0x00, 0x0E, 0x00, 0x00, 0x00, 0x05 }, byId[54..]);

        var byName = IfsExecutor.BuildListAttributes(name, 1200, 0, Utf16("x"), true, false, 1);
        Assert.Equal(new byte[] { 0xFF, 0xFF, 0x00, 0x01 }, byName[34..38]); // all entries, short size
        Assert.Equal(new byte[] { 0x00, 0x00, 0x00, 0x08, 0x00, 0x07, 0x00, 0x78 }, byName[54..]);
    }

    [Fact]
    public void ListAttributesByHandleRequestsOwnerName()
    {
        var p = IfsExecutor.BuildListAttributesByHandle(100, IfsExecutor.OwnerNameFlag, 2);
        byte[] expected = Concat(
            Header(54, 20, 0x000A, 2),
            new byte[] { 0x00, 0x00 },
            BigEndian32(100),
            new byte[2],
            new byte[] { 0x00, 0x00, 0x00, 0x01 },
            new byte[] { 0x00, 0x00 },
            new byte[] { 0xFF, 0xFF },
            new byte[] { 0x00, 0x46 },               // OA1 + OA2 of the open instance
            new byte[] { 0x00, 0x00 },
            new byte[] { 0x00, 0x00, 0x00, 0x0E, 0x00, 0x10 },
            BigEndian32(0x800),                      // flags 1: owner name
            new byte[4]);
        Assert.Equal(expected, p);
    }

    [Fact]
    public void CloseRenameAndDeleteLayouts()
    {
        var close = IfsExecutor.BuildClose(100, 1);
        Assert.Equal(41, close.Length);
        Assert.Equal(new byte[] { 0x00, 0x00, 0x00, 0x64, 0x00, 0x02, 0xFF, 0xFF, 0x00, 0x64 }, close[22..32]);

        byte[] src = Utf16("/a"), dst = Utf16("/b");
        var rename = IfsExecutor.BuildRename(src, dst, 1200, true, 1);
        Assert.Equal(20 + 16 + 10 + 10, rename.Length);
        Assert.Equal(0x000F, BinaryPrimitives.ReadUInt16BigEndian(rename.AsSpan(18)));
        Assert.Equal(new byte[] { 0x00, 0x01 }, rename[34..36]);
        Assert.Equal(new byte[] { 0x00, 0x00, 0x00, 0x0A, 0x00, 0x03 }, rename[36..42]);
        Assert.Equal(new byte[] { 0x00, 0x00, 0x00, 0x0A, 0x00, 0x04 }, rename[46..52]);

        var deleteFile = IfsExecutor.BuildDeleteFile(src, 1200, 1);
        Assert.Equal(new byte[] { 0x00, 0x00, 0x00, 0x0A, 0x00, 0x02 }, deleteFile[28..34]);
        var mkdir = IfsExecutor.BuildCreateDirectory(src, 1200, 1);
        Assert.Equal(0x000D, BinaryPrimitives.ReadUInt16BigEndian(mkdir.AsSpan(18)));
        Assert.Equal(new byte[] { 0x00, 0x00, 0x00, 0x0A, 0x00, 0x01 }, mkdir[28..34]);
        var rmdir = IfsExecutor.BuildDeleteDirectory(src, 1200, 1);
        Assert.Equal(new byte[] { 0x00, 0x00, 0x00, 0x0A, 0x00, 0x01 }, rmdir[30..36]);
    }

    [Fact]
    public void SetSizeAtLevel16UsesLargeSize()
    {
        var p = IfsExecutor.BuildSetSize(100, 3_000_000_000, 16, 1);
        Assert.Equal(76, p.Length);
        Assert.Equal(new byte[] { 0x00, 0x01 }, p[58..60]);
        Assert.Equal(3_000_000_000, BinaryPrimitives.ReadInt64BigEndian(p.AsSpan(68)));
    }

    // ---------------------------------------------------------------------------------
    // Replies
    // ---------------------------------------------------------------------------------

    private static byte[] Reply(int length, int template, int replyId)
    {
        var r = new byte[length];
        HostServerSessionBase.WriteHostServerEnvelope(r, 0xE002, (uint)length, (ushort)template, (ushort)replyId, 0);
        return r;
    }

    [Fact]
    public void ParsesExchangeAttributesReply()
    {
        var r = Reply(38, 18, 0x8009);
        BinaryPrimitives.WriteUInt16BigEndian(r.AsSpan(22), 16);
        BinaryPrimitives.WriteUInt32BigEndian(r.AsSpan(26), 65536);
        BinaryPrimitives.WriteUInt16BigEndian(r.AsSpan(36), 1200);
        Assert.Equal((16, 65536u, 1200), IfsExecutor.ParseExchangeAttributes(r));
    }

    [Fact]
    public void ParsesOpenReplyWithLargeSize()
    {
        var r = Reply(97, 77, 0x8002);
        BinaryPrimitives.WriteInt32BigEndian(r.AsSpan(22), 42);
        BinaryPrimitives.WriteUInt16BigEndian(r.AsSpan(34), 1208);
        BinaryPrimitives.WriteUInt16BigEndian(r.AsSpan(36), 2);
        BinaryPrimitives.WriteUInt32BigEndian(r.AsSpan(38), 1_700_000_000);
        BinaryPrimitives.WriteUInt32BigEndian(r.AsSpan(42), 500_000);
        BinaryPrimitives.WriteUInt32BigEndian(r.AsSpan(62), 1);
        BinaryPrimitives.WriteInt64BigEndian(r.AsSpan(89), 6_000_000_000);

        var open = IfsExecutor.ParseOpen(r, 16);
        Assert.Equal(42, open.Handle);
        Assert.Equal(1208, open.DataCcsid);
        Assert.Equal(2, open.ActionTaken);
        Assert.Equal(6_000_000_000, open.Size);
        Assert.Equal(DateTimeOffset.FromUnixTimeMilliseconds(1_700_000_000_500), open.Created);
        Assert.Equal(1, IfsExecutor.ParseOpen(r, 2).Size); // short size below level 16
    }

    [Fact]
    public void ParsesReadReplyAndChainIndicator()
    {
        var r = Reply(33, 4, 0x8003);
        BinaryPrimitives.WriteUInt16BigEndian(r.AsSpan(20), 1);
        BinaryPrimitives.WriteInt32BigEndian(r.AsSpan(24), 9);
        BinaryPrimitives.WriteUInt16BigEndian(r.AsSpan(28), 0x0020);
        "xyz"u8.CopyTo(r.AsSpan(30));
        Assert.Equal("xyz"u8.ToArray(), IfsExecutor.ParseRead(r).ToArray());
        Assert.False(IfsExecutor.IsEndOfChain(r));

        BinaryPrimitives.WriteInt32BigEndian(r.AsSpan(24), 100);
        Assert.Throws<InvalidDataException>(() => IfsExecutor.ParseRead(r));
    }

    [Fact]
    public void ParsesWriteAndReturnCodeReplies()
    {
        var w = Reply(32, 12, 0x800B);
        BinaryPrimitives.WriteUInt16BigEndian(w.AsSpan(22), 0);
        BinaryPrimitives.WriteInt32BigEndian(w.AsSpan(28), 7);
        Assert.Equal((0, 7), IfsExecutor.ParseWrite(w));

        var rc = FakeIfsServer.ReturnCode(2);
        Assert.Equal(2, IfsExecutor.ParseReturnCode(rc));
        Assert.True(IfsExecutor.IsEndOfChain(rc));
    }

    [Fact]
    public void ParsesListAttributesEntryWithOwnerAndCcsid()
    {
        byte[] name = Utf16("f.txt");
        var oa1 = new byte[234];
        SharpSeries.Encoding.CcsidConverter.GetBytes(37, "QSECOFR   ").CopyTo(oa1, 224);
        var oa2 = new byte[136];
        BinaryPrimitives.WriteUInt16BigEndian(oa2.AsSpan(134), 1208);
        int length = 92 + 6 + name.Length + 6 + oa1.Length + 6 + oa2.Length;
        var r = Reply(length, 72, 0x8005);
        BinaryPrimitives.WriteUInt32BigEndian(r.AsSpan(22), 1_000_000);
        BinaryPrimitives.WriteUInt32BigEndian(r.AsSpan(46), 12);
        BinaryPrimitives.WriteInt32BigEndian(r.AsSpan(50), 0x21); // archive | read-only
        BinaryPrimitives.WriteUInt16BigEndian(r.AsSpan(54), 1);
        BinaryPrimitives.WriteUInt16BigEndian(r.AsSpan(73), 1200);
        BinaryPrimitives.WriteInt32BigEndian(r.AsSpan(77), 9);
        BinaryPrimitives.WriteInt64BigEndian(r.AsSpan(81), 5_000_000_000);
        int at = 92;
        foreach (var (cp, body) in new[] { (0x0002, name), (0x0010, oa1), (0x000F, oa2) })
        {
            BinaryPrimitives.WriteInt32BigEndian(r.AsSpan(at), body.Length + 6);
            BinaryPrimitives.WriteUInt16BigEndian(r.AsSpan(at + 4), (ushort)cp);
            body.CopyTo(r, at + 6);
            at += body.Length + 6;
        }

        var e = IfsExecutor.ParseListAttributes(r, 16);
        Assert.Equal(name, e.Name);
        Assert.Equal(5_000_000_000, e.Size);
        Assert.True(e.IsFile);
        Assert.False(e.IsDirectory);
        Assert.False(e.IsSymbolicLink);
        Assert.Equal(new byte[] { 0, 0, 0, 9 }, e.RestartId);
        Assert.Equal(1208, e.DataCcsid);
        Assert.Equal("QSECOFR", SharpSeries.Encoding.CcsidConverter.GetString(37, e.OwnerBytes!).Trim());
        Assert.Equal(DateTimeOffset.FromUnixTimeSeconds(1_000_000), e.Created);
        Assert.Equal(12, IfsExecutor.ParseListAttributes(r, 2).Size); // short size below level 8
    }

    [Fact]
    public void DirectoryAndSymbolicLinkFlags()
    {
        var r = Reply(98, 72, 0x8005);
        BinaryPrimitives.WriteInt32BigEndian(r.AsSpan(50), 0x10);
        BinaryPrimitives.WriteUInt16BigEndian(r.AsSpan(54), 2);
        Assert.True(IfsExecutor.ParseListAttributes(r, 16).IsDirectory);

        r[91] = 1; // symbolic link flag
        var link = IfsExecutor.ParseListAttributes(r, 16);
        Assert.True(link.IsSymbolicLink);
        Assert.True(link.IsDirectory); // a link to a directory
    }

    [Theory]
    [InlineData(2, IfsError.FileNotFound)]
    [InlineData(3, IfsError.PathNotFound)]
    [InlineData(5, IfsError.AccessDenied)]
    [InlineData(32, IfsError.SharingViolation)]
    [InlineData(4636, IfsError.ExitProgramDenied)]
    [InlineData(9999, IfsError.Unknown)]
    public void ReturnCodesMapToErrors(int rc, IfsError error)
    {
        var ex = IfsException.Create(rc, "/x", "open");
        Assert.Equal(rc, ex.ReturnCode);
        Assert.Equal(error, ex.Error);
        Assert.Equal("/x", ex.Path);
        Assert.Contains("/x", ex.Message);
        Assert.IsAssignableFrom<IOException>(ex);
    }

    [Fact]
    public void ExceptionClassifiers()
    {
        Assert.True(IfsException.Create(2, null, "x").IsNotFound);
        Assert.True(IfsException.Create(3, null, "x").IsNotFound);
        Assert.True(IfsException.Create(5, null, "x").IsAccessDenied);
        Assert.True(IfsException.Create(1, null, "x").IsInUse);
        Assert.True(IfsException.Create(32, null, "x").IsInUse);
    }
}
