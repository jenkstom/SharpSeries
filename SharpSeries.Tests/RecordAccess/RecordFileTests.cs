using System.Buffers.Binary;
using SharpSeries.Encoding;
using SharpSeries.RecordAccess;
using SharpSeries.Tests.HostServer;
using Record = SharpSeries.RecordAccess.Record;

namespace SharpSeries.Tests.RecordAccess;

public class RecordFileTests
{
    // --- golden requests -----------------------------------------------------------

    [Fact]
    public void Excsat_IsGolden()
    {
        // The EXCSAT JTOpen sends: EXTNAM, SRVCLSNM "QAS" and the manager levels.
        const string expected =
            "007ED0010001007810410009115ED1E3F4F0F0000B114700070009D8C1E2006014041403000314230003140500031406000314070003147400051458000114570003140C000314190003141E000314220003240F0003143200031433000314400009143B0003240700031463000314650003143C0003147F000414A00004";
        Assert.Equal(expected, Convert.ToHexString(DdmProtocol.BuildExcsat(1)));
    }

    [Fact]
    public void Accsec_IsGolden()
    {
        var dss = DdmProtocol.BuildAccsec(2, 6, new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 });
        Assert.Equal("001CD00100020016106D000611A20006000C11DC0102030405060708", Convert.ToHexString(dss));
    }

    [Fact]
    public void Secchk_IsGolden()
    {
        var user = CcsidConverter.GetBytes(37, "ME        ");
        var dss = DdmProtocol.BuildSecchk(3, 6, user, new byte[] { 0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF, 0x11, 0x22 });
        Assert.Equal("002AD0010003" + "0024106E" + "000611A20006" + "000E11A0D4C54040404040404040" + "000C11A1AABBCCDDEEFF1122",
            Convert.ToHexString(dss));
    }

    [Fact]
    public void GetByKey_IsGolden()
    {
        var dss = DdmProtocol.BuildGetByKey(5, DdmProtocol.DeclaredName(1), DdmProtocol.Name10("SSLT"), DdmProtocol.KeyEqual,
            DdmProtocol.ShareRead, new byte[] { 0, 0, 0, 7 }, 1);
        const string expected =
            "0043D0010005" + "003DD00E" + "000C1136F140404040404040" + "0008D1190B000003" +
            "0025D105" + "01000AE2E2D3E3404040404040" + "0F00020000" + "08000400000001" + "07000400000007" + "FF";
        Assert.Equal(expected, Convert.ToHexString(dss));
    }

    [Fact]
    public void Ufcb_NamesFileLibraryMemberAndFormat()
    {
        var ufcb = DdmProtocol.BuildUfcb("sslt_rla", "tom", "*FIRST", update: true, keyed: true, "SSLT_RLA");
        Assert.Equal(109, ufcb.Length);
        Assert.Equal("SSLT_RLA  ", Ebcdic(ufcb.AsSpan(0, 10)));
        Assert.Equal("TOM       ", Ebcdic(ufcb.AsSpan(12, 10)));
        Assert.Equal("*FIRST    ", Ebcdic(ufcb.AsSpan(24, 10)));
        Assert.Equal(0x3C | 0x1002, BinaryPrimitives.ReadUInt16BigEndian(ufcb.AsSpan(46)));
        Assert.Equal(60, BinaryPrimitives.ReadUInt16BigEndian(ufcb.AsSpan(83)));
        Assert.Equal(0x00, ufcb[85]);                                 // keyed access path
        Assert.Equal(0x40, ufcb[88]);                                 // blocking: update
        Assert.Equal("SSLT_RLA  ", Ebcdic(ufcb.AsSpan(97, 10)));
        Assert.Equal(32767, BinaryPrimitives.ReadUInt16BigEndian(ufcb.AsSpan(107)));

        var readOnly = DdmProtocol.BuildUfcb("F", "L", "*FIRST", update: false, keyed: false, "F");
        Assert.Equal(0x20 | 0x1002, BinaryPrimitives.ReadUInt16BigEndian(readOnly.AsSpan(46)));
        Assert.Equal(0x80, readOnly[85]);                             // arrival sequence
        Assert.Equal(0xC0, readOnly[88]);
    }

    [Fact]
    public void DeclaredName_IsEbcdicDigitsPaddedWithBlanks()
        => Assert.Equal("F1F2F3F040404040", Convert.ToHexString(DdmProtocol.DeclaredName(1230)));

    [Fact]
    public void ContinuedObjects_AreParsedWithTheirFourByteLength()
    {
        // LL 0x8008 means the real length follows in 4 bytes.
        var body = new byte[] { 0x80, 0x08, 0xD4, 0x05, 0, 0, 0, 3, 9, 8, 7, 0x00, 0x05, 0xD4, 0x02, 0x42 };
        var objects = DdmProtocol.ParseObjects(body);
        Assert.Equal(2, objects.Count);
        Assert.Equal(new byte[] { 9, 8, 7 }, objects[0].Data);
        Assert.Equal(DdmProtocol.S38IOFB, objects[1].CodePoint);
    }

    // --- records ---------------------------------------------------------------------

    private static RecordFormat TestFormat() => new("SSLT", new[]
    {
        new RecordField("ID", RecordFieldType.Integer),
        new RecordField("NAME", RecordFieldType.VarChar, 10),
        new RecordField("AMT", RecordFieldType.Packed, 7, 2),
        new RecordField("D", RecordFieldType.Date, nullable: true),
    }, new[] { "ID" });

    [Fact]
    public void Record_RoundTripsThroughTheBuffer()
    {
        var format = TestFormat();
        Assert.Equal(4 + 12 + 4 + 10, format.RecordLength);
        Assert.Equal(16, format["AMT"].Offset);
        var record = new Record(format) { ["ID"] = 7, ["NAME"] = "Ada", ["AMT"] = 12.34m, ["D"] = new DateTime(2026, 12, 14) };
        var (data, nulls) = record.ToBytes();
        Assert.Equal("00000007" + "0003C18481" + "00000000000000", Convert.ToHexString(data.AsSpan(0, 16)));
        Assert.Equal("0001234F", Convert.ToHexString(data.AsSpan(16, 4)));
        Assert.Equal("2026-12-14", Ebcdic(data.AsSpan(20, 10)));
        Assert.All(nulls, n => Assert.False(n));

        var back = Record.FromBytes(format, data, new byte[] { 0xF0, 0xF0, 0xF0, 0xF1 }, 5);
        Assert.Equal(7, back["ID"]);
        Assert.Equal("Ada", back["NAME"]);
        Assert.Equal(12.34m, back["AMT"]);
        Assert.True(back.IsNull("D"));
        Assert.Equal(5, back.RecordNumber);
        Assert.Equal(12.34m, back.GetValue<decimal>("amt"));
    }

    [Fact]
    public void Record_NullInANonNullableFieldThrows()
    {
        var record = new Record(TestFormat()) { ["NAME"] = null };
        Assert.Throws<InvalidOperationException>(() => record.ToBytes());
    }

    [Fact]
    public void Record_NewRecordHasDefaults()
    {
        var record = new Record(TestFormat());
        Assert.Equal(0, record["ID"]);
        Assert.Equal("", record["NAME"]);
        Assert.Equal(0m, record["AMT"]);
        Assert.Null(record["D"]);
    }

    [Fact]
    public void Field_TooLongTextThrows()
    {
        var record = new Record(TestFormat()) { ["NAME"] = "much too long a name" };
        Assert.Throws<ArgumentException>(() => record.ToBytes());
    }

    [Theory]
    [InlineData("INTEGER", 4, 0, 4)]
    [InlineData("VARCHAR", 20, 0, 22)]
    [InlineData("CHAR", 5, 0, 5)]
    [InlineData("DECIMAL", 9, 2, 5)]
    [InlineData("NUMERIC", 9, 2, 9)]
    [InlineData("DATE", 4, 0, 10)]
    [InlineData("TIME", 3, 0, 8)]
    [InlineData("TIMESTMP", 10, 6, 26)]
    [InlineData("BIGINT", 8, 0, 8)]
    [InlineData("SMALLINT", 2, 0, 2)]
    [InlineData("FLOAT", 8, 0, 8)]
    [InlineData("GRAPHIC", 5, 0, 10)]
    public void CatalogTypes_MapToBufferLengths(string type, int length, int scale, int byteLength)
        => Assert.Equal(byteLength, RecordFormat.FromCatalog("C", type, length, scale, type == "GRAPHIC" ? 1200 : 37, false).ByteLength);

    // --- flow against a fake DDM server ------------------------------------------------

    private const int RecordIncrement = 36;    // 30 bytes of data, a 2-byte gap, a 4-byte null map
    private const int NullMapOffset = 32;

    private static byte[] Dss(byte type, bool chained, ushort correlation, params (ushort Cp, byte[] Data)[] objects)
    {
        int length = 6 + objects.Sum(o => 4 + o.Data.Length);
        var dss = new byte[length];
        BinaryPrimitives.WriteUInt16BigEndian(dss, (ushort)length);
        dss[2] = 0xD0;
        dss[3] = (byte)(type | (chained ? 0x40 : 0));
        BinaryPrimitives.WriteUInt16BigEndian(dss.AsSpan(4), correlation);
        int o = 6;
        foreach (var (cp, data) in objects)
        {
            BinaryPrimitives.WriteUInt16BigEndian(dss.AsSpan(o), (ushort)(4 + data.Length));
            BinaryPrimitives.WriteUInt16BigEndian(dss.AsSpan(o + 2), cp);
            data.CopyTo(dss, o + 4);
            o += 4 + data.Length;
        }
        return dss;
    }

    private static byte[] Param(ushort cp, params byte[] data)
    {
        var p = new byte[4 + data.Length];
        BinaryPrimitives.WriteUInt16BigEndian(p, (ushort)p.Length);
        BinaryPrimitives.WriteUInt16BigEndian(p.AsSpan(2), cp);
        data.CopyTo(p, 4);
        return p;
    }

    private static byte[] Message(string id, string text, int severity = 30)
    {
        var t = CcsidConverter.GetBytes(37, text);
        var mtext = new byte[2 + t.Length];
        BinaryPrimitives.WriteUInt16BigEndian(mtext, (ushort)t.Length);
        t.CopyTo(mtext, 2);
        return Concat(Param(DdmProtocol.SVRCOD, 0, (byte)severity), Param(DdmProtocol.S38MID, CcsidConverter.GetBytes(37, id)), Param(DdmProtocol.S38MTEXT, mtext));
    }

    private static byte[] Iofb(int recordNumber)
    {
        var iofb = new byte[64];
        BinaryPrimitives.WriteInt32BigEndian(iofb.AsSpan(10), RecordIncrement);
        BinaryPrimitives.WriteUInt16BigEndian(iofb.AsSpan(14), 1);
        BinaryPrimitives.WriteInt32BigEndian(iofb.AsSpan(55), recordNumber);
        return iofb;
    }

    private static byte[] Opnfb()
    {
        var f = new byte[100];
        BinaryPrimitives.WriteUInt16BigEndian(f.AsSpan(31), 30);      // record length (2 bytes)
        BinaryPrimitives.WriteInt32BigEndian(f.AsSpan(33), 4096);     // input buffer length, which follows it
        BinaryPrimitives.WriteInt32BigEndian(f.AsSpan(43), 2);
        BinaryPrimitives.WriteUInt16BigEndian(f.AsSpan(61), 1);
        BinaryPrimitives.WriteUInt16BigEndian(f.AsSpan(63), RecordIncrement);
        f[79] = 0x40;                                                 // null capable
        BinaryPrimitives.WriteUInt16BigEndian(f.AsSpan(80), NullMapOffset);
        return f;
    }

    private static byte[] RecordBuffer(int id, string name, bool dateNull)
    {
        var record = new Record(TestFormat()) { ["ID"] = id, ["NAME"] = name, ["AMT"] = 1.5m, ["D"] = dateNull ? null : new DateTime(2026, 1, 2) };
        var (data, _) = record.ToBytes();
        var buf = new byte[RecordIncrement + 6];
        data.CopyTo(buf, 0);
        for (int i = 0; i < 4; i++) buf[NullMapOffset + i] = (byte)(dateNull && i == 3 ? 0xF1 : 0xF0);
        BinaryPrimitives.WriteInt32BigEndian(buf.AsSpan(RecordIncrement + 2), id);
        return buf;
    }

    private static ushort Command(byte[] request) => BinaryPrimitives.ReadUInt16BigEndian(request.AsSpan(8));
    private static ushort Corr(byte[] request) => BinaryPrimitives.ReadUInt16BigEndian(request.AsSpan(4));

    /// <summary>A DDM server for a 2-record keyed file; DES sign-on after refusing SHA-1.</summary>
    private static IEnumerable<byte[]> FakeDdm(byte[] req, int[]? reads = null)
    {
        ushort c = Corr(req);
        switch (Command(req))
        {
            case DdmProtocol.EXCSAT:
                return new[] { Dss(2, false, c, (DdmProtocol.EXCSATRD, Param(DdmProtocol.EXTNAM, CcsidConverter.GetBytes(37, "QRWTSRVR")))) };
            case DdmProtocol.ACCSEC:
                ushort secmec = BinaryPrimitives.ReadUInt16BigEndian(req.AsSpan(14));
                return secmec == 6
                    ? new[] { Dss(2, false, c, (DdmProtocol.ACCSECRD, Concat(Param(DdmProtocol.SECMEC, 0, 6), Param(DdmProtocol.SECTKN, 9, 9, 9, 9, 9, 9, 9, 9)))) }
                    : new[] { Dss(2, false, c, (DdmProtocol.ACCSECRD, Param(DdmProtocol.SECMEC, 0, 6))) };
            case DdmProtocol.SECCHK:
                return new[] { Dss(2, false, c, (DdmProtocol.SECCHKRD, Concat(Param(DdmProtocol.SVRCOD, 0, 0), Param(DdmProtocol.SECCHKCD, 0)))) };
            case DdmProtocol.S38OPEN:
                return new[] { Dss(3, false, c, (DdmProtocol.S38OPNFB, Opnfb())) };
            case DdmProtocol.S38GET:
                byte type = req[26];
                if (type == DdmProtocol.TypeNext && reads != null && reads[0]++ > 0)
                    return new[] { Dss(3, true, c, (DdmProtocol.S38IOFB, Iofb(0))), Dss(2, false, c, (DdmProtocol.S38MSGRM, Message("CPF5001", "End of file"))) };
                int id = type == DdmProtocol.TypeLast ? 2 : 1;
                return new[] { Dss(3, true, c, (DdmProtocol.S38BUF, RecordBuffer(id, "Row" + id, id == 2))), Dss(3, false, c, (DdmProtocol.S38IOFB, Iofb(id))) };
            case DdmProtocol.S38GETK:
                int key = BinaryPrimitives.ReadInt32BigEndian(req.AsSpan(62));
                if (key == 99)
                    return new[] { Dss(3, true, c, (DdmProtocol.S38IOFB, Iofb(0))), Dss(2, false, c, (DdmProtocol.S38MSGRM, Message("CPF5006", "Record not found"))) };
                // Buffer and feedback in one unchained DSS.
                return new[] { Dss(3, false, c, (DdmProtocol.S38BUF, RecordBuffer(key, "Key" + key, false)), (DdmProtocol.S38IOFB, Iofb(key))) };
            case DdmProtocol.S38PUTM:
                int newId = BinaryPrimitives.ReadInt32BigEndian(req.AsSpan(22 + 10));
                if (newId == 1)
                    return new[] { Dss(3, true, c, (DdmProtocol.S38IOFB, Iofb(0))), Dss(2, false, c, (DdmProtocol.S38MSGRM, Message("CPF5026", "Duplicate key"))) };
                return new[] { Dss(3, false, c, (DdmProtocol.S38IOFB, Iofb(3))) };
            case DdmProtocol.S38UPDAT:
            case DdmProtocol.S38DEL:
                return new[] { Dss(3, false, c, (DdmProtocol.S38IOFB, Iofb(1))) };
            case DdmProtocol.S38FEOD:
                return new[] { Dss(3, true, c, (DdmProtocol.S38IOFB, Iofb(0))), Dss(2, false, c, (DdmProtocol.S38MSGRM, Message("CPF5001", "End of file"))) };
            case DdmProtocol.S38CLOSE:
                return new[] { Dss(2, false, c, (DdmProtocol.S38MSGRM, Message("CPF4123", "Closed", 0))) };
            default:
                return new[] { Dss(2, false, c, (0x124C, Param(DdmProtocol.SVRCOD, 0, 8))) };
        }
    }

    private static RecordFile NewFile(ScriptedServer server)
        => new("Server=127.0.0.1;User ID=me;Password=secret;Connection Timeout=10", "TOM", "SSLT") { Port = server.Port };

    [Fact]
    public async Task Flow_SignsOnOpensReadsWritesUpdatesDeletesAndCloses()
    {
        var reads = new int[1];
        using var server = new ScriptedServer(req => FakeDdm(req, reads).ToList(), ddm: true);
        await using var file = NewFile(server);
        await file.OpenAsync(TestFormat(), RecordFileAccess.ReadWrite);
        Assert.Equal(2, file.RecordCountAtOpen);

        var first = await file.ReadNextAsync();
        Assert.NotNull(first);
        Assert.Equal(1, first!["ID"]);
        Assert.Equal("Row1", first["NAME"]);
        Assert.Equal(new DateTime(2026, 1, 2), first["D"]);
        Assert.Equal(1, first.RecordNumber);
        Assert.Null(await file.ReadNextAsync());                     // CPF5001

        var last = await file.ReadLastAsync();
        Assert.True(last!.IsNull("D"));
        Assert.Equal(2, last.RecordNumber);

        var keyed = await file.ReadByKeyAsync(42);
        Assert.Equal("Key42", keyed!["NAME"]);
        Assert.Null(await file.ReadByKeyAsync(99));                   // CPF5006

        var added = file.NewRecord();
        added["ID"] = 3; added["NAME"] = "New"; added["AMT"] = 9.99m;
        await file.WriteAsync(added);

        var dup = file.NewRecord();
        dup["ID"] = 1;
        var ex = await Assert.ThrowsAsync<RecordAccessException>(() => file.WriteAsync(dup));
        Assert.Equal("CPF5026", ex.MessageId);

        keyed["NAME"] = "Changed";
        await file.UpdateCurrentAsync(keyed);
        await file.DeleteCurrentAsync();
        await file.PositionBeforeFirstAsync();
        await file.CloseAsync();
        Assert.False(file.IsOpen);

        var requests = server.Requests;
        var commands = requests.Select(Command).ToList();
        Assert.Equal(new ushort[]
        {
            DdmProtocol.EXCSAT, DdmProtocol.ACCSEC, DdmProtocol.ACCSEC, DdmProtocol.SECCHK, DdmProtocol.S38OPEN,
            DdmProtocol.S38GET, DdmProtocol.S38GET, DdmProtocol.S38GET, DdmProtocol.S38GETK, DdmProtocol.S38GETK,
            DdmProtocol.S38PUTM, DdmProtocol.S38PUTM, DdmProtocol.S38UPDAT, DdmProtocol.S38DEL, DdmProtocol.S38FEOD, DdmProtocol.S38CLOSE,
        }, commands);

        // SHA-1 first, then DES (6) as the server asked.
        Assert.Equal(8, BinaryPrimitives.ReadUInt16BigEndian(requests[1].AsSpan(14)));
        Assert.Equal(6, BinaryPrimitives.ReadUInt16BigEndian(requests[2].AsSpan(14)));

        // SECCHK carries the DES substitute for the client and server seeds.
        var secchk = requests[3];
        var clientSeed = requests[2].AsSpan(20, 8).ToArray();
        var expected = DdmSession.DesSubstitute(CcsidConverter.GetBytes(37, "ME        "), "secret", clientSeed, new byte[] { 9, 9, 9, 9, 9, 9, 9, 9 });
        Assert.Equal("ME        ", Ebcdic(secchk.AsSpan(20, 10)));
        Assert.Equal(Convert.ToHexString(expected), Convert.ToHexString(secchk.AsSpan(34, 8)));

        // PUTM is chained to an S38BUF with the record and the null map at the slot's end.
        var putm = requests[10];
        Assert.Equal(0x51, putm[3]);                                  // request, chained, same correlator
        Assert.Equal(DdmProtocol.S38BUF, BinaryPrimitives.ReadUInt16BigEndian(putm.AsSpan(22 + 8)));
        Assert.Equal(3, BinaryPrimitives.ReadInt32BigEndian(putm.AsSpan(22 + 10)));
        Assert.Equal(new byte[] { 0xF0, 0xF0, 0xF0, 0xF1 }, putm.AsSpan(22 + 10 + RecordIncrement - 4, 4).ToArray());
        Assert.Equal(Corr(putm), BinaryPrimitives.ReadUInt16BigEndian(putm.AsSpan(22 + 4)));
    }

    [Fact]
    public async Task SignOn_InvalidPasswordThrowsWithTheSecurityCheckCode()
    {
        using var server = new ScriptedServer(req => Command(req) == DdmProtocol.SECCHK
            ? new[] { Dss(2, false, Corr(req), (DdmProtocol.SECCHKRD, Concat(Param(DdmProtocol.SVRCOD, 0, 8), Param(DdmProtocol.SECCHKCD, 0x0F)))) }
            : FakeDdm(req), ddm: true);
        await using var file = NewFile(server);
        var ex = await Assert.ThrowsAsync<RecordAccessException>(() => file.OpenAsync(TestFormat()));
        Assert.Equal(0x0F, ex.SecurityCheckCode);
        Assert.Contains("password is not valid", ex.Message);
        Assert.False(file.IsOpen);
    }

    [Fact]
    public void ClientSeed_FirstByteIsZero()
    {
        // V7R5's DDM server answers ACCSEC with SECCHKCD 0x0B when the client seed's first
        // byte is 0xE7 or more; JTOpen's time-based seed always starts with zero.
        for (int i = 0; i < 1000; i++)
            Assert.Equal(0, DdmSession.NewClientSeed()[0]);
        Assert.Equal(8, DdmSession.NewClientSeed().Length);
    }

    [Fact]
    public async Task SignOn_SucceedsWithAServerThatRejectsHighSeeds()
    {
        // A server that behaves like V7R5: any seed starting at 0xE7 is refused. Sign on
        // repeatedly so a random first byte would have failed.
        for (int i = 0; i < 40; i++)
        {
            using var server = new ScriptedServer(req => Command(req) == DdmProtocol.ACCSEC && req[20] >= 0xE7
                ? new[] { Dss(2, false, Corr(req), (DdmProtocol.ACCSECRD, Concat(Param(DdmProtocol.SECMEC, 0, 6), Param(DdmProtocol.SECCHKCD, 0x0B)))) }
                : FakeDdm(req), ddm: true);
            await using var file = NewFile(server);
            await file.OpenAsync(TestFormat());
            Assert.True(file.IsOpen);
        }
    }

    [Fact]
    public async Task SignOn_SecurityCheckCodeInAccsecReplyIsReported()
    {
        using var server = new ScriptedServer(req => Command(req) == DdmProtocol.ACCSEC
            ? new[] { Dss(2, false, Corr(req), (DdmProtocol.ACCSECRD, Concat(Param(DdmProtocol.SECMEC, 0, 6), Param(DdmProtocol.SECCHKCD, 0x0B)))) }
            : FakeDdm(req), ddm: true);
        await using var file = NewFile(server);
        var ex = await Assert.ThrowsAsync<RecordAccessException>(() => file.OpenAsync(TestFormat()));
        Assert.Equal(0x0B, ex.SecurityCheckCode);
        Assert.Contains("security token is not valid", ex.Message);
    }

    [Fact]
    public async Task Open_FileNotFoundThrowsTheHostMessage()
    {
        using var server = new ScriptedServer(req => Command(req) == DdmProtocol.S38OPEN
            ? new[] { Dss(2, false, Corr(req), (DdmProtocol.S38MSGRM, Message("CPF4101", "File SSLT in library TOM not found."))) }
            : FakeDdm(req), ddm: true);
        await using var file = NewFile(server);
        var ex = await Assert.ThrowsAsync<RecordAccessException>(() => file.OpenAsync(TestFormat()));
        Assert.Equal("CPF4101", ex.MessageId);
        Assert.Contains("not found", ex.Message);
    }

    [Fact]
    public async Task ReadOnly_RejectsWritesAndArrivalSequenceRejectsKeyedReads()
    {
        using var server = new ScriptedServer(req => FakeDdm(req).ToList(), ddm: true);
        await using var file = NewFile(server);
        file.ArrivalSequence = true;
        await file.OpenAsync(TestFormat(), RecordFileAccess.ReadOnly);
        await Assert.ThrowsAsync<InvalidOperationException>(() => file.WriteAsync(file.NewRecord()));
        await Assert.ThrowsAsync<InvalidOperationException>(() => file.ReadByKeyAsync(1));
        var open = server.Requests.Single(r => Command(r) == DdmProtocol.S38OPEN);
        Assert.Equal(0x80, open[26 + 85]);                            // UFCB: arrival sequence
    }

    [Fact]
    public async Task ContinuedReplies_AreJoined()
    {
        // An EXCSATRD split into a 10-byte first segment and a continuation.
        var full = Dss(2, false, 1, (DdmProtocol.EXCSATRD, Param(DdmProtocol.EXTNAM, CcsidConverter.GetBytes(37, "QRWTSRVR"))));
        var first = full[..10];
        BinaryPrimitives.WriteUInt16BigEndian(first, 0x8000 | 10);
        var rest = full[10..];
        var cont = Concat(new byte[] { 0, (byte)(rest.Length + 2) }, rest);
        int calls = 0;
        using var server = new ScriptedServer(req => calls++ == 0 ? new[] { first, cont } : FakeDdm(req), ddm: true);
        await using var file = NewFile(server);
        await file.OpenAsync(TestFormat());
        Assert.True(file.IsOpen);
    }

    private static string Ebcdic(ReadOnlySpan<byte> bytes) => CcsidConverter.GetString(37, bytes);

    private static byte[] Concat(params byte[][] parts) => parts.SelectMany(p => p).ToArray();
}
