using System.Buffers.Binary;
using SharpSeries.Encoding;

namespace SharpSeries.RecordAccess;

/// <summary>
/// Builders and parsers for the DDM (Distributed Data Management) data streams the
/// IBM i DDM server (port 446) uses for record-level access. Each request is a DSS:
/// a 6-byte header (length, 0xD0, format flags, correlation) followed by one command
/// (LL, code point, parameters). Layouts follow JTOpen's AS400File implementation.
/// </summary>
internal static class DdmProtocol
{
    public const int Port = 446;
    public const int TlsPort = 448;

    // DSS format byte: low nibble is the type, high bits are flags.
    public const byte TypeRequest = 0x01;
    public const byte TypeReply = 0x02;
    public const byte TypeObject = 0x03;
    public const byte FlagChained = 0x40;
    public const byte FlagSameCorrelator = 0x10;

    // Code points.
    public const ushort EXCSAT = 0x1041, EXCSATRD = 0x1443, EXTNAM = 0x115E, SRVCLSNM = 0x1147, MGRLVLLS = 0x1404, CHRSTRDR = 0x0009;
    public const ushort ACCSEC = 0x106D, ACCSECRD = 0x14AC, SECMEC = 0x11A2, SECTKN = 0x11DC, SECCHKCD = 0x11A4;
    public const ushort SECCHK = 0x106E, SECCHKRD = 0x1219, USRID = 0x11A0, PASSWORD = 0x11A1;
    public const ushort DCLNAM = 0x1136, S38OPTL = 0xD119, S38CTLL = 0xD105, S38UFCB = 0xD11F, S38CLOST = 0xD121;
    public const ushort S38OPEN = 0xD011, S38CLOSE = 0xD004, S38GET = 0xD00C, S38GETD = 0xD00D, S38GETK = 0xD00E;
    public const ushort S38PUTM = 0xD013, S38UPDAT = 0xD019, S38DEL = 0xD007, S38FEOD = 0xD00B;
    public const ushort S38BUF = 0xD405, S38IOFB = 0xD402, S38OPNFB = 0xD404, S38MSGRM = 0xD201;
    public const ushort SVRCOD = 0x1149, S38MID = 0xD112, S38MTEXT = 0xD116;

    // Security mechanisms.
    public const ushort SecmecSubstitutePassword = 6;   // DES password substitute (QPWDLVL 0/1)
    public const ushort SecmecStrongPassword = 8;       // SHA-1 password substitute (QPWDLVL 2/3)
    public const ushort SecmecEncryptedUserPassword = 9;

    // S38OPTL type byte.
    public const byte TypeFirst = 1, TypeLast = 2, TypeNext = 3, TypePrevious = 4, TypeSame = 0x21, TypeRelativeRecord = 8;
    public const byte KeyBefore = 0x09, KeyAtOrBefore = 0x0A, KeyEqual = 0x0B, KeyAtOrAfter = 0x0C, KeyAfter = 0x0D;
    // S38OPTL share byte.
    public const byte ShareRead = 0, ShareReadRelease = 2, ShareUpdate = 3;
    // S38OPTL data byte.
    public const byte DataRecord = 0, NoData = 1;
    // S38OPTL operation byte.
    public const byte OperGet = 1, OperGetD = 2, OperGetK = 3, OperUpdate = 7;

    /// <summary>Writes a 6-byte DSS header.</summary>
    public static void WriteHeader(Span<byte> dss, byte format, ushort correlation)
    {
        BinaryPrimitives.WriteUInt16BigEndian(dss, (ushort)dss.Length);
        dss[2] = 0xD0;
        dss[3] = format;
        BinaryPrimitives.WriteUInt16BigEndian(dss[4..], correlation);
    }

    /// <summary>EXCSAT: exchange server attributes, naming the managers and levels we need.</summary>
    public static byte[] BuildExcsat(ushort correlation)
    {
        (ushort Manager, ushort Level)[] managers =
        {
            (0x1403, 3), (0x1423, 3), (0x1405, 3), (0x1406, 3), (0x1407, 3), (0x1474, 5), (0x1458, 1),
            (0x1457, 3), (0x140C, 3), (0x1419, 3), (0x141E, 3), (0x1422, 3), (0x240F, 3), (0x1432, 3),
            (0x1433, 3), (0x1440, 9), (0x143B, 3), (0x2407, 3), (0x1463, 3), (0x1465, 3), (0x143C, 3),
            (0x147F, 4), (0x14A0, 4),
        };
        byte[] extName = CcsidConverter.GetBytes(37, "JT400");      // the client name the server expects
        byte[] className = CcsidConverter.GetBytes(37, "QAS");
        int length = 6 + 4 + (4 + extName.Length) + (4 + 4 + className.Length) + (4 + managers.Length * 4);
        var dss = new byte[length];
        WriteHeader(dss, TypeRequest, correlation);
        var w = new Writer(dss, 6);
        w.U16((ushort)(length - 6)); w.U16(EXCSAT);
        w.U16((ushort)(4 + extName.Length)); w.U16(EXTNAM); w.Bytes(extName);
        w.U16((ushort)(8 + className.Length)); w.U16(SRVCLSNM); w.U16((ushort)(4 + className.Length)); w.U16(CHRSTRDR); w.Bytes(className);
        w.U16((ushort)(4 + managers.Length * 4)); w.U16(MGRLVLLS);
        foreach (var (manager, level) in managers) { w.U16(manager); w.U16(level); }
        return dss;
    }

    /// <summary>ACCSEC: ask for a security mechanism, sending our 8-byte seed.</summary>
    public static byte[] BuildAccsec(ushort correlation, ushort secmec, ReadOnlySpan<byte> clientSeed)
    {
        var dss = new byte[28];
        WriteHeader(dss, TypeRequest, correlation);
        var w = new Writer(dss, 6);
        w.U16(22); w.U16(ACCSEC);
        w.U16(6); w.U16(SECMEC); w.U16(secmec);
        w.U16(12); w.U16(SECTKN); w.Bytes(clientSeed[..8]);
        return dss;
    }

    /// <summary>SECCHK: user ID (10 bytes, EBCDIC) and password substitute.</summary>
    public static byte[] BuildSecchk(ushort correlation, ushort secmec, ReadOnlySpan<byte> userId, ReadOnlySpan<byte> substitute)
    {
        int length = 6 + 4 + 6 + 14 + 4 + substitute.Length;
        var dss = new byte[length];
        WriteHeader(dss, TypeRequest, correlation);
        var w = new Writer(dss, 6);
        w.U16((ushort)(length - 6)); w.U16(SECCHK);
        w.U16(6); w.U16(SECMEC); w.U16(secmec);
        w.U16(14); w.U16(USRID); w.Bytes(userId[..10]);
        w.U16((ushort)(4 + substitute.Length)); w.U16(PASSWORD); w.Bytes(substitute);
        return dss;
    }

    /// <summary>The 8-byte declared name of an open file: a number in EBCDIC digits, blank padded.</summary>
    public static byte[] DeclaredName(long number)
    {
        var name = new byte[8];
        name.AsSpan().Fill(0x40);
        string digits = number.ToString(System.Globalization.CultureInfo.InvariantCulture);
        for (int i = 0; i < digits.Length && i < 8; i++) name[i] = (byte)(0xF0 | (digits[i] & 0x0F));
        return name;
    }

    /// <summary>
    /// Builds the user file control block for S38OPEN (JTOpen createUFCB, no commitment
    /// control): file, library and member names, open options, the access path
    /// (arrival or keyed), blocking and the record format name.
    /// </summary>
    public static byte[] BuildUfcb(string file, string library, string member, bool update, bool keyed, string formatName, int ccsid = 37)
    {
        var ufcb = new byte[109];
        Name(ufcb, 0, file, ccsid);
        BinaryPrimitives.WriteUInt16BigEndian(ufcb.AsSpan(10), 72);      // WDMHLIB
        Name(ufcb, 12, library, ccsid);
        BinaryPrimitives.WriteUInt16BigEndian(ufcb.AsSpan(22), 73);      // WDMHMBR
        Name(ufcb, 24, member, ccsid);
        // Open options: input (0x20) or input+output+update+delete (0x3C); no user
        // buffering, no ODP sharing (0x1002).
        BinaryPrimitives.WriteUInt16BigEndian(ufcb.AsSpan(46), (ushort)((update ? 0x3C : 0x20) | 0x1002));
        ufcb[48] = 0xF0; ufcb[49] = 0xF1; ufcb[50] = 0xF0; ufcb[51] = 0xF0;
        ufcb[56] = 0x20;
        ufcb[60] = 0x02;
        int o = 80;
        BinaryPrimitives.WriteUInt16BigEndian(ufcb.AsSpan(o), 6); ufcb[o + 2] = 0x00; o += 3;
        BinaryPrimitives.WriteUInt16BigEndian(ufcb.AsSpan(o), 60); ufcb[o + 2] = keyed ? (byte)0x00 : (byte)0x80; o += 3;
        // Blocking: one record at a time, so record locks and positioning stay exact.
        BinaryPrimitives.WriteUInt16BigEndian(ufcb.AsSpan(o), 58); ufcb[o + 2] = update ? (byte)0x40 : (byte)0xC0;
        BinaryPrimitives.WriteUInt16BigEndian(ufcb.AsSpan(o + 3), 1); o += 5;
        BinaryPrimitives.WriteUInt16BigEndian(ufcb.AsSpan(o), 9);        // record formats
        BinaryPrimitives.WriteUInt16BigEndian(ufcb.AsSpan(o + 2), 1);
        BinaryPrimitives.WriteUInt16BigEndian(ufcb.AsSpan(o + 4), 1);
        Name(ufcb, o + 6, formatName, ccsid); o += 16;
        BinaryPrimitives.WriteUInt16BigEndian(ufcb.AsSpan(o), 32767);   // end of list
        return ufcb;
    }

    public static byte[] BuildOpen(ushort correlation, ReadOnlySpan<byte> dclName, ReadOnlySpan<byte> ufcb)
    {
        var dss = new byte[26 + ufcb.Length];
        WriteHeader(dss, TypeRequest, correlation);
        var w = new Writer(dss, 6);
        w.U16((ushort)(20 + ufcb.Length)); w.U16(S38OPEN);
        w.U16(12); w.U16(DCLNAM); w.Bytes(dclName);
        w.U16((ushort)(4 + ufcb.Length)); w.U16(S38UFCB); w.Bytes(ufcb);
        return dss;
    }

    public static byte[] BuildClose(ushort correlation, ReadOnlySpan<byte> dclName)
    {
        var dss = new byte[27];
        WriteHeader(dss, TypeRequest, correlation);
        var w = new Writer(dss, 6);
        w.U16(21); w.U16(S38CLOSE);
        w.U16(12); w.U16(DCLNAM); w.Bytes(dclName);
        w.U16(5); w.U16(S38CLOST); w.U8(0x02);                       // permanent close
        return dss;
    }

    /// <summary>A command with DCLNAM and S38OPTL only (S38GET, S38FEOD, S38UPDAT).</summary>
    public static byte[] BuildOptionCommand(ushort correlation, ushort command, ReadOnlySpan<byte> dclName, byte type, byte share, byte data, byte operation, bool chained = false)
    {
        var dss = new byte[30];
        WriteHeader(dss, (byte)(TypeRequest | (chained ? FlagChained | FlagSameCorrelator : 0)), correlation);
        var w = new Writer(dss, 6);
        w.U16(24); w.U16(command);
        w.U16(12); w.U16(DCLNAM); w.Bytes(dclName);
        w.U16(8); w.U16(S38OPTL); w.U8(type); w.U8(share); w.U8(data); w.U8(operation);
        return dss;
    }

    /// <summary>S38GETK: read by key. The key is the key fields' buffer bytes, concatenated.</summary>
    public static byte[] BuildGetByKey(ushort correlation, ReadOnlySpan<byte> dclName, ReadOnlySpan<byte> formatName, byte type, byte share, ReadOnlySpan<byte> key, int keyFieldCount)
    {
        int length = 60 + key.Length + 3;
        var dss = new byte[length];
        WriteHeader(dss, TypeRequest, correlation);
        var w = new Writer(dss, 6);
        w.U16((ushort)(length - 6)); w.U16(S38GETK);
        w.U16(12); w.U16(DCLNAM); w.Bytes(dclName);
        w.U16(8); w.U16(S38OPTL); w.U8(type); w.U8(share); w.U8(DataRecord); w.U8(OperGetK);
        w.U16((ushort)(length - 30)); w.U16(S38CTLL);
        w.U8(1); w.U16(10); w.Bytes(formatName[..10]);                // record format
        w.U8(0x0F); w.U16(2); w.U16(0);                               // member number
        w.U8(8); w.U16(4); w.U32((uint)keyFieldCount);                // number of key fields
        w.U8(7); w.U16((ushort)key.Length); w.Bytes(key);             // key value
        w.U8(0xFF);                                                   // end of control list
        return dss;
    }

    /// <summary>S38GETD: read by relative record number.</summary>
    public static byte[] BuildGetByRecordNumber(ushort correlation, ReadOnlySpan<byte> dclName, ReadOnlySpan<byte> formatName, byte share, int recordNumber)
    {
        var dss = new byte[60];
        WriteHeader(dss, TypeRequest, correlation);
        var w = new Writer(dss, 6);
        w.U16(54); w.U16(S38GETD);
        w.U16(12); w.U16(DCLNAM); w.Bytes(dclName);
        w.U16(8); w.U16(S38OPTL); w.U8(TypeRelativeRecord); w.U8(share); w.U8(DataRecord); w.U8(OperGetD);
        w.U16(30); w.U16(S38CTLL);
        w.U8(1); w.U16(10); w.Bytes(formatName[..10]);
        w.U8(0x0F); w.U16(2); w.U16(0);
        w.U8(2); w.U16(4); w.U32((uint)recordNumber);
        w.U8(0xFF);
        return dss;
    }

    /// <summary>S38PUTM or S38DEL: DCLNAM only.</summary>
    public static byte[] BuildNameOnly(ushort correlation, ushort command, ReadOnlySpan<byte> dclName, bool chained)
    {
        var dss = new byte[22];
        WriteHeader(dss, (byte)(TypeRequest | (chained ? FlagChained | FlagSameCorrelator : 0)), correlation);
        var w = new Writer(dss, 6);
        w.U16(16); w.U16(command);
        w.U16(12); w.U16(DCLNAM); w.Bytes(dclName);
        return dss;
    }

    /// <summary>
    /// An S38BUF object holding one record: the record bytes in a slot of
    /// <paramref name="recordIncrement"/> bytes whose tail is the null map (0xF1 = null).
    /// </summary>
    public static byte[] BuildRecordBuffer(ushort correlation, ReadOnlySpan<byte> record, int recordIncrement, ReadOnlySpan<bool> nulls)
    {
        if (recordIncrement < record.Length) recordIncrement = record.Length;
        var dss = new byte[10 + recordIncrement];
        WriteHeader(dss, TypeObject, correlation);
        BinaryPrimitives.WriteUInt16BigEndian(dss.AsSpan(6), (ushort)(4 + recordIncrement));
        BinaryPrimitives.WriteUInt16BigEndian(dss.AsSpan(8), S38BUF);
        record.CopyTo(dss.AsSpan(10));
        int map = 10 + recordIncrement - nulls.Length;
        if (map >= 10 + record.Length)
            for (int i = 0; i < nulls.Length; i++) dss[map + i] = nulls[i] ? (byte)0xF1 : (byte)0xF0;
        return dss;
    }

    /// <summary>The empty S38BUF chained to S38FEOD.</summary>
    public static byte[] BuildEmptyBuffer(ushort correlation)
    {
        var dss = new byte[11];
        WriteHeader(dss, TypeObject, correlation);
        BinaryPrimitives.WriteUInt16BigEndian(dss.AsSpan(6), 5);
        BinaryPrimitives.WriteUInt16BigEndian(dss.AsSpan(8), S38BUF);
        return dss;
    }

    /// <summary>One object (command, reply or data) from a reply chain.</summary>
    internal readonly record struct DdmObject(ushort CodePoint, byte[] Data);

    /// <summary>
    /// Splits a DSS body (after the 6-byte header) into objects. An object whose LL has
    /// the high bit set (0x8008) carries its real length in the next 4 bytes.
    /// </summary>
    public static List<DdmObject> ParseObjects(ReadOnlySpan<byte> body)
    {
        var list = new List<DdmObject>();
        int o = 0;
        while (o + 4 <= body.Length)
        {
            int ll = BinaryPrimitives.ReadUInt16BigEndian(body[o..]);
            ushort cp = BinaryPrimitives.ReadUInt16BigEndian(body[(o + 2)..]);
            int dataStart, dataLength;
            if ((ll & 0x8000) != 0)
            {
                int extra = ll & 0x7FFF;                       // count of the header + length bytes
                if (o + extra > body.Length) break;
                dataLength = (int)BinaryPrimitives.ReadUInt32BigEndian(body[(o + 4)..]);
                dataStart = o + extra;
            }
            else
            {
                if (ll < 4) break;
                dataStart = o + 4;
                dataLength = ll - 4;
            }
            dataLength = Math.Min(dataLength, body.Length - dataStart);
            list.Add(new DdmObject(cp, body.Slice(dataStart, dataLength).ToArray()));
            o = dataStart + dataLength;
        }
        return list;
    }

    /// <summary>The (code point, data) parameters inside a command or reply object.</summary>
    public static List<(ushort CodePoint, byte[] Data)> ParseParameters(ReadOnlySpan<byte> data)
    {
        var list = new List<(ushort, byte[])>();
        int o = 0;
        while (o + 4 <= data.Length)
        {
            int ll = BinaryPrimitives.ReadUInt16BigEndian(data[o..]);
            if (ll < 4 || o + ll > data.Length) break;
            list.Add((BinaryPrimitives.ReadUInt16BigEndian(data[(o + 2)..]), data.Slice(o + 4, ll - 4).ToArray()));
            o += ll;
        }
        return list;
    }

    /// <summary>A message from an S38MSGRM reply: ID, text and severity.</summary>
    public readonly record struct HostMessage(string? Id, string? Text, int Severity);

    public static HostMessage ParseMessage(ReadOnlySpan<byte> msgrm, int ccsid = 37)
    {
        string? id = null, text = null;
        int severity = 0;
        foreach (var (cp, data) in ParseParameters(msgrm))
        {
            switch (cp)
            {
                case SVRCOD when data.Length >= 2: severity = BinaryPrimitives.ReadUInt16BigEndian(data); break;
                case S38MID: id = CcsidConverter.GetString(ccsid, data).Trim(); break;
                case S38MTEXT when data.Length >= 2:
                    int len = Math.Min(BinaryPrimitives.ReadUInt16BigEndian(data), data.Length - 2);
                    text = CcsidConverter.GetString(ccsid, data.AsSpan(2, len)).Trim();
                    break;
            }
        }
        return new HostMessage(id, text, severity);
    }

    private static void Name(byte[] buffer, int offset, string name, int ccsid)
    {
        buffer.AsSpan(offset, 10).Fill(0x40);
        var bytes = CcsidConverter.GetBytes(ccsid, name.ToUpperInvariant());
        bytes.AsSpan(0, Math.Min(10, bytes.Length)).CopyTo(buffer.AsSpan(offset));
    }

    /// <summary>The 10-byte blank-padded EBCDIC form of an object name.</summary>
    public static byte[] Name10(string name, int ccsid = 37)
    {
        var b = new byte[10];
        Name(b, 0, name, ccsid);
        return b;
    }

    private ref struct Writer
    {
        private readonly Span<byte> _buffer;
        private int _offset;
        public Writer(Span<byte> buffer, int offset) { _buffer = buffer; _offset = offset; }
        public void U8(byte v) => _buffer[_offset++] = v;
        public void U16(ushort v) { BinaryPrimitives.WriteUInt16BigEndian(_buffer[_offset..], v); _offset += 2; }
        public void U32(uint v) { BinaryPrimitives.WriteUInt32BigEndian(_buffer[_offset..], v); _offset += 4; }
        public void Bytes(ReadOnlySpan<byte> v) { v.CopyTo(_buffer[_offset..]); _offset += v.Length; }
    }
}
