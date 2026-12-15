// This file is a derivative work of JTOpen (IFS*Req.java, IFS*Rep.java,
// IFSFileDescriptorImplRemote.java and IFSFileImplRemote.java).
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 1997-2010 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.
// This file has been modified from the original.

using System.Buffers.Binary;

namespace SharpSeries.HostServer;

/// <summary>
/// Builds requests for, and parses replies from, the IBM i File Host Server
/// (QPWFSERVSO, service "as-file", server ID 0xE002) that gives access to the
/// integrated file system.
/// </summary>
/// <remarks>
/// File server packets carry a 2-byte chain indicator at offset 20 that counts as part
/// of the template. A reply whose chain indicator has bit 0 set is followed by more
/// replies to the same request (list attributes and read replies arrive this way).
/// All integers are big-endian. Dates are 8 bytes: seconds then microseconds since
/// 1970-01-01 GMT (GMT is requested in the exchange of attributes).
/// </remarks>
internal static class IfsExecutor
{
    public const ushort FileServerId = 0xE002;

    // Request IDs.
    public const ushort ExchangeAttributesRequestId = 0x0016;
    public const ushort OpenRequestId = 0x0002;
    public const ushort ReadRequestId = 0x0003;
    public const ushort WriteRequestId = 0x0004;
    public const ushort CommitRequestId = 0x0006;
    public const ushort CloseRequestId = 0x0009;
    public const ushort ListAttributesRequestId = 0x000A;
    public const ushort ChangeAttributesRequestId = 0x000B;
    public const ushort DeleteFileRequestId = 0x000C;
    public const ushort CreateDirectoryRequestId = 0x000D;
    public const ushort DeleteDirectoryRequestId = 0x000E;
    public const ushort RenameRequestId = 0x000F;

    // Reply IDs.
    public const ushort ReturnCodeReplyId = 0x8001;
    public const ushort OpenReplyId = 0x8002;
    public const ushort ReadReplyId = 0x8003;
    public const ushort CloseReplyId = 0x8004;
    public const ushort ListAttributesReplyId = 0x8005;
    public const ushort ExchangeAttributesReplyId = 0x8009;
    public const ushort WriteReplyId = 0x800B;

    // Open: access intent.
    public const int AccessRead = 1;
    public const int AccessWrite = 2;

    // Open: sharing (what other openers are denied).
    public const int DenyNone = 0;
    public const int DenyReaders = 1;
    public const int DenyWriters = 2;
    public const int DenyReadersAndWriters = 3;

    // Open: what to do when the file does / does not exist.
    public const int OpenCreateOpen = 1;    // create if missing, else open
    public const int OpenCreateReplace = 2; // create if missing, else truncate
    public const int OpenCreateFail = 4;    // create, fail if it exists
    public const int OpenFailOpen = 8;      // open, fail if missing
    public const int OpenFailReplace = 16;  // truncate, fail if missing

    // Object types in list attributes replies.
    public const int ObjectTypeFile = 1;
    public const int ObjectTypeDirectory = 2;
    public const int ObjectTypeSymbolicLink = 3;

    public const int FixedAttributeReadOnly = 0x01;
    public const int FixedAttributeHidden = 0x02;
    public const int FixedAttributeDirectory = 0x10;

    /// <summary>Datastream level requested from V6R1 and later servers (8-byte offsets and sizes).</summary>
    public const int RequestedDatastreamLevel = 16;

    /// <summary>The File Server limit for one read request (JTOpen MAX_BYTES_PER_READ).</summary>
    public const int MaxBytesPerRead = 16_000_000;

    /// <summary>Requests the owner name in the OA1 structure of a list attributes reply.</summary>
    public const int OwnerNameFlag = 0x00000800;

    private const int HeaderLength = 20;
    private const int LlCpLength = 6;

    /// <summary>
    /// The path-name CCSIDs the client prefers, in order: UTF-16 (1200), Unicode (13488)
    /// and the old Unicode (61952), as JTOpen sends for V5R3 and later.
    /// </summary>
    private static readonly ushort[] PreferredCcsids = [0x04B0, 0x34B0, 0xF200];

    private static byte[] NewPacket(int length, int templateLength, ushort reqRepId, uint correlation)
    {
        var p = new byte[length];
        HostServerSessionBase.WriteHostServerEnvelope(p, FileServerId, (uint)length, (ushort)templateLength, reqRepId, correlation);
        return p;
    }

    private static void U16(byte[] p, int offset, int value) => BinaryPrimitives.WriteUInt16BigEndian(p.AsSpan(offset, 2), (ushort)value);
    private static void U32(byte[] p, int offset, uint value) => BinaryPrimitives.WriteUInt32BigEndian(p.AsSpan(offset, 4), value);
    private static void I32(byte[] p, int offset, int value) => BinaryPrimitives.WriteInt32BigEndian(p.AsSpan(offset, 4), value);
    private static void I64(byte[] p, int offset, long value) => BinaryPrimitives.WriteInt64BigEndian(p.AsSpan(offset, 8), value);

    /// <summary>Sets the chain indicator: 1 tells the server more requests of the chain follow.</summary>
    public static void SetChainIndicator(byte[] packet, bool more) => U16(packet, 20, more ? 1 : 0);

    // -----------------------------------------------------------------------------------
    // Requests
    // -----------------------------------------------------------------------------------

    /// <summary>
    /// Exchange attributes (IFSExchangeAttrReq): GMT dates, server-style return codes,
    /// PC pattern matching, no data block limit, the requested datastream level and the
    /// preferred path-name CCSIDs.
    /// </summary>
    public static byte[] BuildExchangeAttributes(int datastreamLevel, uint correlation)
    {
        const int template = 10;
        int length = HeaderLength + template + LlCpLength + 2 * PreferredCcsids.Length;
        var p = NewPacket(length, template, ExchangeAttributesRequestId, correlation);
        U16(p, 22, datastreamLevel);
        U16(p, 24, 4 /* GMT */ | 2 /* PC pattern match */);
        U32(p, 26, 0xFFFFFFFF);
        U32(p, 30, (uint)(LlCpLength + 2 * PreferredCcsids.Length));
        U16(p, 34, 0x000A);
        for (int i = 0; i < PreferredCcsids.Length; i++)
            U16(p, 36 + 2 * i, PreferredCcsids[i]);
        return p;
    }

    /// <summary>Open a stream file by name (IFSOpenReq).</summary>
    public static byte[] BuildOpen(byte[] name, int nameCcsid, int dataCcsid, int access, int sharing, int openOption, int datastreamLevel, uint correlation)
    {
        int template = datastreamLevel < 16 ? 36 : 44;
        int nameLl = HeaderLength + template;
        var p = NewPacket(nameLl + LlCpLength + name.Length, template, OpenRequestId, correlation);
        U16(p, 22, nameCcsid);
        U32(p, 24, 1);                // working directory handle
        U16(p, 28, dataCcsid);
        U16(p, 30, access);
        U16(p, 32, sharing);
        U16(p, 34, 0);                // no data conversion
        U16(p, 36, openOption);
        U32(p, 38, 0);                // create size
        U32(p, 42, 0);                // fixed attributes
        U16(p, 46, 1);                // attribute list level
        U32(p, 48, 0);                // pre-read offset
        U32(p, 52, 0);                // pre-read length
        // DSL >= 16: 8-byte "large create size" at 56, zero.
        U32(p, nameLl, (uint)(name.Length + LlCpLength));
        U16(p, nameLl + 4, 0x0002);
        name.CopyTo(p, nameLl + LlCpLength);
        return p;
    }

    /// <summary>Read from an open file (IFSReadReq).</summary>
    public static byte[] BuildRead(int handle, long offset, int length, int datastreamLevel, uint correlation)
    {
        int template = datastreamLevel < 16 ? 22 : 38;
        var p = NewPacket(HeaderLength + template, template, ReadRequestId, correlation);
        I32(p, 22, handle);
        U32(p, 26, 0);                // base offset
        if (datastreamLevel < 16)
            I32(p, 30, (int)Math.Min(offset, int.MaxValue));
        I32(p, 34, length);
        U32(p, 38, 0);                // pre-read length
        if (datastreamLevel >= 16)
        {
            I64(p, 42, 0);            // large base offset
            I64(p, 50, offset);       // large relative offset
        }
        return p;
    }

    /// <summary>Write to an open file (IFSWriteReq). The data is never converted (CCSID 0xFFFF).</summary>
    public static byte[] BuildWrite(int handle, long offset, ReadOnlySpan<byte> data, bool forceToStorage, int datastreamLevel, uint correlation)
    {
        int template = datastreamLevel < 16 ? 18 : 34;
        int dataLl = HeaderLength + template;
        var p = NewPacket(dataLl + LlCpLength + data.Length, template, WriteRequestId, correlation);
        I32(p, 22, handle);
        U32(p, 26, 0);                // base offset
        if (datastreamLevel < 16)
            I32(p, 30, (int)Math.Min(offset, int.MaxValue));
        U16(p, 34, forceToStorage ? 3 : 2);
        U16(p, 36, 0xFFFF);
        if (datastreamLevel >= 16)
        {
            I64(p, 38, 0);
            I64(p, 46, offset);
        }
        U32(p, dataLl, (uint)(data.Length + LlCpLength));
        U16(p, dataLl + 4, 0x0020);
        data.CopyTo(p.AsSpan(dataLl + LlCpLength));
        return p;
    }

    /// <summary>Close an open file (IFSCloseReq).</summary>
    public static byte[] BuildClose(int handle, uint correlation)
    {
        const int template = 21;
        var p = NewPacket(HeaderLength + template, template, CloseRequestId, correlation);
        I32(p, 22, handle);
        U16(p, 26, 2);                // data flags: do not force to storage
        U16(p, 28, 0xFFFF);
        U16(p, 30, 100);              // amount accessed
        // access history (1 byte) and modify date (8 bytes) stay zero
        return p;
    }

    /// <summary>Force the data of an open file to storage (IFSCommitReq).</summary>
    public static byte[] BuildCommit(int handle, uint correlation)
    {
        const int template = 6;
        var p = NewPacket(HeaderLength + template, template, CommitRequestId, correlation);
        I32(p, 22, handle);
        return p;
    }

    /// <summary>Change the size of an open file (IFSChangeAttrsReq by handle).</summary>
    public static byte[] BuildSetSize(int handle, long size, int datastreamLevel, uint correlation)
    {
        int template = datastreamLevel < 16 ? 48 : 56;
        var p = NewPacket(HeaderLength + template, template, ChangeAttributesRequestId, correlation);
        I32(p, 22, handle);
        U32(p, 28, 1);                // working directory handle
        U16(p, 32, 1);                // attribute list level
        U16(p, 58, 1);                // set flags: change the size
        if (datastreamLevel < 16)
            I32(p, 64, (int)Math.Min(size, int.MaxValue));
        else
            I64(p, 68, size);
        return p;
    }

    /// <summary>
    /// List attributes by name (IFSListAttrsReq). The name may end in a pattern. A restart
    /// name or ID continues a listing after the entry it names.
    /// </summary>
    public static byte[] BuildListAttributes(byte[] name, int nameCcsid, int maxGetCount, byte[]? restart, bool restartIsName, bool longFileSize, uint correlation)
    {
        const int template = 20;
        int nameLl = HeaderLength + template;
        int length = nameLl + LlCpLength + name.Length + (restart != null ? LlCpLength + restart.Length : 0);
        var p = NewPacket(length, template, ListAttributesRequestId, correlation);
        I32(p, 22, 0);                // no file handle
        U16(p, 26, nameCcsid);
        U32(p, 28, 1);                // working directory handle
        U16(p, 32, 0);                // no authority required
        U16(p, 34, maxGetCount <= 0 ? 0xFFFF : maxGetCount);
        U16(p, 36, longFileSize ? 0x0101 : 0x0001);
        U16(p, 38, 0);                // POSIX pattern matching
        U32(p, nameLl, (uint)(name.Length + LlCpLength));
        U16(p, nameLl + 4, 0x0002);
        name.CopyTo(p, nameLl + LlCpLength);
        if (restart != null)
        {
            int at = nameLl + LlCpLength + name.Length;
            U32(p, at, (uint)(restart.Length + LlCpLength));
            U16(p, at + 4, restartIsName ? 0x0007 : 0x000E);
            restart.CopyTo(p, at + LlCpLength);
        }
        return p;
    }

    /// <summary>
    /// List attributes of an open file (IFSListAttrsReq by handle) returning both the OA1
    /// and OA2 structures (owner name, data CCSID).
    /// </summary>
    public static byte[] BuildListAttributesByHandle(int handle, int flags1, uint correlation)
    {
        const int template = 20;
        var p = NewPacket(HeaderLength + template + 14, template, ListAttributesRequestId, correlation);
        I32(p, 22, handle);
        U32(p, 28, 1);                // working directory handle
        U16(p, 32, 0);                // no authority required
        U16(p, 34, 0xFFFF);
        U16(p, 36, 0x46);             // OA1 + OA2 of the open instance
        U16(p, 38, 0);
        U32(p, 40, 14);
        U16(p, 44, 0x0010);
        I32(p, 46, flags1);
        I32(p, 50, 0);
        return p;
    }

    /// <summary>Create a directory (IFSCreateDirReq).</summary>
    public static byte[] BuildCreateDirectory(byte[] name, int nameCcsid, uint correlation)
        => BuildNameRequest(CreateDirectoryRequestId, 0x0001, name, nameCcsid, correlation);

    /// <summary>Delete a file (IFSDeleteFileReq).</summary>
    public static byte[] BuildDeleteFile(byte[] name, int nameCcsid, uint correlation)
        => BuildNameRequest(DeleteFileRequestId, 0x0002, name, nameCcsid, correlation);

    private static byte[] BuildNameRequest(ushort reqId, int codePoint, byte[] name, int nameCcsid, uint correlation)
    {
        const int template = 8;
        int nameLl = HeaderLength + template;
        var p = NewPacket(nameLl + LlCpLength + name.Length, template, reqId, correlation);
        U16(p, 22, nameCcsid);
        U32(p, 24, 1);                // working directory handle
        U32(p, nameLl, (uint)(name.Length + LlCpLength));
        U16(p, nameLl + 4, codePoint);
        name.CopyTo(p, nameLl + LlCpLength);
        return p;
    }

    /// <summary>Delete an empty directory (IFSDeleteDirReq).</summary>
    public static byte[] BuildDeleteDirectory(byte[] name, int nameCcsid, uint correlation)
    {
        const int template = 10;
        int nameLl = HeaderLength + template;
        var p = NewPacket(nameLl + LlCpLength + name.Length, template, DeleteDirectoryRequestId, correlation);
        U16(p, 22, nameCcsid);
        U32(p, 24, 1);
        U16(p, 28, 0);                // flags
        U32(p, nameLl, (uint)(name.Length + LlCpLength));
        U16(p, nameLl + 4, 0x0001);
        name.CopyTo(p, nameLl + LlCpLength);
        return p;
    }

    /// <summary>Rename (move) a file or directory (IFSRenameReq).</summary>
    public static byte[] BuildRename(byte[] source, byte[] target, int nameCcsid, bool replace, uint correlation)
    {
        const int template = 16;
        int sourceLl = HeaderLength + template;
        int targetLl = sourceLl + LlCpLength + source.Length;
        var p = NewPacket(targetLl + LlCpLength + target.Length, template, RenameRequestId, correlation);
        U16(p, 22, nameCcsid);
        U16(p, 24, nameCcsid);
        U32(p, 26, 1);
        U32(p, 30, 1);
        U16(p, 34, replace ? 1 : 0);
        U32(p, sourceLl, (uint)(source.Length + LlCpLength));
        U16(p, sourceLl + 4, 0x0003);
        source.CopyTo(p, sourceLl + LlCpLength);
        U32(p, targetLl, (uint)(target.Length + LlCpLength));
        U16(p, targetLl + 4, 0x0004);
        target.CopyTo(p, targetLl + LlCpLength);
        return p;
    }

    // -----------------------------------------------------------------------------------
    // Replies
    // -----------------------------------------------------------------------------------

    private static int R16(byte[] r, int offset) => BinaryPrimitives.ReadUInt16BigEndian(r.AsSpan(offset, 2));
    private static int R32(byte[] r, int offset) => BinaryPrimitives.ReadInt32BigEndian(r.AsSpan(offset, 4));
    private static uint RU32(byte[] r, int offset) => BinaryPrimitives.ReadUInt32BigEndian(r.AsSpan(offset, 4));
    private static long R64(byte[] r, int offset) => BinaryPrimitives.ReadInt64BigEndian(r.AsSpan(offset, 8));

    private static void Require(byte[] reply, int length, string what)
    {
        if (reply.Length < length)
            throw new InvalidDataException($"File server {what} reply is {reply.Length} bytes, expected at least {length}.");
    }

    public static ushort GetReplyId(byte[] reply) => BinaryPrimitives.ReadUInt16BigEndian(reply.AsSpan(18, 2));

    /// <summary>True when no further reply to the same request follows this one.</summary>
    public static bool IsEndOfChain(byte[] reply) => reply.Length < 22 || (R16(reply, 20) & 1) == 0;

    /// <summary>The return code of a return code reply (0x8001), close reply (0x8004) or write reply (0x800B).</summary>
    public static int ParseReturnCode(byte[] reply)
    {
        Require(reply, 24, "return code");
        return R16(reply, 22);
    }

    /// <summary>Converts an 8-byte file server date (seconds, microseconds since 1970 GMT).</summary>
    public static DateTimeOffset ParseDate(byte[] reply, int offset)
    {
        long seconds = RU32(reply, offset);
        long micros = RU32(reply, offset + 4);
        return DateTimeOffset.FromUnixTimeMilliseconds(seconds * 1000 + micros / 1000);
    }

    /// <summary>Exchange attributes reply (IFSExchangeAttrRep).</summary>
    public static (int DatastreamLevel, uint MaxDataBlockSize, int PreferredCcsid) ParseExchangeAttributes(byte[] reply)
    {
        Require(reply, 38, "exchange attributes");
        return (R16(reply, 22), RU32(reply, 26), R16(reply, 36));
    }

    /// <summary>Open reply (IFSOpenRep).</summary>
    public static IfsOpenResult ParseOpen(byte[] reply, int datastreamLevel)
    {
        Require(reply, 66, "open");
        long size = datastreamLevel >= 16 && reply.Length >= 97 ? R64(reply, 89) : RU32(reply, 62);
        return new IfsOpenResult(R32(reply, 22), R16(reply, 34), R16(reply, 36), size,
            ParseDate(reply, 38), ParseDate(reply, 46), ParseDate(reply, 54));
    }

    /// <summary>The data of a read reply (IFSReadRep).</summary>
    public static ReadOnlyMemory<byte> ParseRead(byte[] reply)
    {
        Require(reply, 30, "read");
        int ll = R32(reply, 24);
        int length = ll - LlCpLength;
        if (length < 0 || 30 + length > reply.Length)
            throw new InvalidDataException($"File server read reply declares {length} data bytes but carries {reply.Length - 30}.");
        return reply.AsMemory(30, length);
    }

    /// <summary>Write reply (IFSWriteRep): return code and the bytes the server did not write.</summary>
    public static (int ReturnCode, int BytesNotWritten) ParseWrite(byte[] reply)
    {
        Require(reply, 32, "write");
        return (R16(reply, 22), R32(reply, 28));
    }

    /// <summary>One entry of a list attributes reply (IFSListAttrsRep).</summary>
    public static IfsRawEntry ParseListAttributes(byte[] reply, int datastreamLevel)
    {
        Require(reply, 81, "list attributes");
        int templateLength = R16(reply, 16);
        int fixedAttributes = R32(reply, 50);
        int objectType = R16(reply, 54);
        int nameCcsid = R16(reply, 73);
        byte[] restartId = reply.AsSpan(77, 4).ToArray();

        long size = RU32(reply, 46);
        if (datastreamLevel >= 8 && datastreamLevel != 0xF4F4 && templateLength >= 69 && reply.Length >= 89)
            size = R64(reply, 81);
        bool symbolicLink = objectType == ObjectTypeSymbolicLink
            || (datastreamLevel >= 8 && datastreamLevel != 0xF4F4 && templateLength >= 72 && reply.Length > 91 && reply[91] == 1);

        // Optional/variable section: the name (CP 0x0002) and any OA1 (0x0010) / OA2 (0x000F) structures.
        byte[] name = [];
        byte[]? oa1 = null, oa2 = null;
        int at = HeaderLength + templateLength;
        while (at + LlCpLength <= reply.Length)
        {
            int ll = R32(reply, at);
            int cp = R16(reply, at + 4);
            if (ll < LlCpLength || at + ll > reply.Length) break;
            var body = reply.AsSpan(at + LlCpLength, ll - LlCpLength).ToArray();
            switch (cp)
            {
                case 0x0002: name = body; break;
                case 0x0010: oa1 ??= body; break;
                case 0x000F: oa2 ??= body; break;
            }
            at += ll;
        }

        byte[]? ownerBytes = oa1 != null && oa1.Length >= 234 ? oa1.AsSpan(224, 10).ToArray() : null;
        int? dataCcsid = null;
        if (oa2 != null)
        {
            int ccsidAt = datastreamLevel switch { 0 => 126, 0xF4F4 => 142, _ => 134 };
            if (oa2.Length >= ccsidAt + 2) dataCcsid = BinaryPrimitives.ReadUInt16BigEndian(oa2.AsSpan(ccsidAt, 2));
        }

        return new IfsRawEntry(name, nameCcsid, ParseDate(reply, 22), ParseDate(reply, 30), ParseDate(reply, 38),
            size, fixedAttributes, objectType, symbolicLink, restartId, ownerBytes, dataCcsid);
    }
}

/// <summary>What an open reply reports.</summary>
internal readonly record struct IfsOpenResult(int Handle, int DataCcsid, int ActionTaken, long Size,
    DateTimeOffset Created, DateTimeOffset Modified, DateTimeOffset Accessed);

/// <summary>One list attributes reply, before the name is decoded.</summary>
internal sealed record IfsRawEntry(byte[] Name, int NameCcsid, DateTimeOffset Created, DateTimeOffset Modified, DateTimeOffset Accessed,
    long Size, int FixedAttributes, int ObjectType, bool IsSymbolicLink, byte[] RestartId, byte[]? OwnerBytes, int? DataCcsid)
{
    // JTOpen determineIsDirectory / determineIsFile: only "file" and "directory" object
    // types count, and the fixed attributes decide which (a symbolic link is resolved).
    public bool IsDirectory => (ObjectType == IfsExecutor.ObjectTypeFile || ObjectType == IfsExecutor.ObjectTypeDirectory)
        && (FixedAttributes & IfsExecutor.FixedAttributeDirectory) != 0;

    public bool IsFile => (ObjectType == IfsExecutor.ObjectTypeFile || ObjectType == IfsExecutor.ObjectTypeDirectory)
        && (FixedAttributes & IfsExecutor.FixedAttributeDirectory) == 0;
}
