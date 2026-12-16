// This file is a derivative work of JTOpen (NPDataStream.java, NPCodePoint.java,
// NPCPAttributeValue.java, NPCPAttributeIDList.java, NPConversation.java).
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 1997-2003 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.
// This file has been modified from the original.

using System.Buffers.Binary;
using SharpSeries.Encoding;

namespace SharpSeries.HostServer;

/// <summary>
/// Builds and parses network print server (as-netprt, QNPSERVS) data streams.
/// </summary>
/// <remarks>
/// A request is the 20-byte host-server header (the ReqRep ID is the object type, e.g.
/// 1 for a spooled file) followed by a 12-byte template: action (2), flags (4), return
/// code (2) and an extra-object count (4). Then come code points, each LL (4, including
/// the 6-byte header), ID (2) and data, in ascending ID order. The reply carries the
/// object type with the high bit set (0x8001 for a spooled file), the template with
/// a return code, and code points. Bit 0x80000000 of the reply flags means more replies
/// follow (a list arrives one entry per reply).
/// </remarks>
internal static class NetworkPrintExecutor
{
    public const ushort ServerId = 0xE003;
    public const int TemplateLength = 12;
    public const int CodePointOffset = 32;

    // Object types (the request's ReqRep ID).
    public const ushort ObjectSpooledFile = 0x0001;
    public const ushort ObjectNpServer = 0x0008;

    // Actions.
    public const ushort ActionOpen = 0x0002;
    public const ushort ActionRead = 0x0003;
    public const ushort ActionClose = 0x0005;
    public const ushort ActionHold = 0x0006;
    public const ushort ActionRelease = 0x0007;
    public const ushort ActionDelete = 0x000A;
    public const ushort ActionRetrieveAttributes = 0x000F;
    public const ushort ActionList = 0x0016;

    // Return codes.
    public const int RcOk = 0x0000;
    public const int RcInvalidRequestAction = 0x0004;
    public const int RcNotAuthorized = 0x0008;
    public const int RcCpfMessage = 0x0009;
    public const int RcReadIncomplete = 0x0012;
    public const int RcReadEof = 0x0013;
    public const int RcEmptyList = 0x0014;
    public const int RcSpooledFileNotFound = 0x001E;

    // Code point IDs.
    public const ushort CpSpooledFileId = 0x0001;
    public const ushort CpSelection = 0x0006;
    public const ushort CpAttributeList = 0x0007;
    public const ushort CpAttributeValue = 0x0008;
    public const ushort CpData = 0x0009;
    public const ushort CpSpooledFileHandle = 0x000C;

    // Attribute value types.
    public const ushort TypeFourByte = 0x0003;
    public const ushort TypeString = 0x0005;

    // Attribute IDs (PrintObject.ATTR_*).
    public const int AttrDate = 0x22;
    public const int AttrFormType = 0x30;
    public const int AttrJobName = 0x3B;
    public const int AttrJobNumber = 0x3C;
    public const int AttrJobUser = 0x3E;
    public const int AttrOutQueueLibrary = 0x49;
    public const int AttrOutQueue = 0x4A;
    public const int AttrSpooledFile = 0x68;
    public const int AttrSpooledFileNumber = 0x69;
    public const int AttrStatus = 0x6A;
    public const int AttrTime = 0x6E;
    public const int AttrPages = 0x6F;
    public const int AttrUserData = 0x74;
    public const int AttrNumBytes = 0x7D;
    public const int AttrMessageText = 0x80;
    public const int AttrMessageHelp = 0x81;
    public const int AttrServerCcsid = 0x8A;
    public const int AttrMessageId = 0x93;
    public const int AttrHoldType = 0x9E;
    public const int AttrPrecomputeNumBytes = 0xB8;
    public const int AttrJobSystem = 0xFB;

    /// <summary>The attributes asked for when listing spooled files.</summary>
    public static readonly int[] ListAttributes =
    {
        AttrDate, AttrFormType, AttrJobName, AttrJobNumber, AttrJobUser, AttrOutQueueLibrary,
        AttrOutQueue, AttrSpooledFile, AttrSpooledFileNumber, AttrStatus, AttrTime, AttrPages,
        AttrUserData, AttrJobSystem,
    };

    /// <summary>The attributes that identify a spooled file, in its ID code point.</summary>
    public static readonly int[] IdAttributes =
    {
        AttrDate, AttrJobName, AttrJobNumber, AttrJobUser, AttrSpooledFile, AttrSpooledFileNumber,
        AttrTime, AttrJobSystem,
    };

    /// <summary>
    /// Builds a request: header, template and the given code points (empty ones are
    /// skipped, as JTOpen does), sorted by ID.
    /// </summary>
    public static byte[] BuildRequest(ushort objectType, ushort action, uint correlation, params (ushort Id, byte[] Data)[] codePoints)
    {
        var points = codePoints.Where(c => c.Data.Length > 0).OrderBy(c => c.Id).ToArray();
        int length = CodePointOffset + points.Sum(c => 6 + c.Data.Length);
        var packet = new byte[length];
        HostServerSessionBase.WriteHostServerEnvelope(packet, ServerId, (uint)length, TemplateLength, objectType, correlation);
        BinaryPrimitives.WriteUInt16BigEndian(packet.AsSpan(20), action);
        // Flags, return code and extra-object count are zero on a request.
        int offset = CodePointOffset;
        foreach (var (id, data) in points)
        {
            BinaryPrimitives.WriteInt32BigEndian(packet.AsSpan(offset), 6 + data.Length);
            BinaryPrimitives.WriteUInt16BigEndian(packet.AsSpan(offset + 4), id);
            data.CopyTo(packet, offset + 6);
            offset += 6 + data.Length;
        }
        return packet;
    }

    /// <summary>
    /// Encodes an attribute-value code point body: count (2), entry size (2, always 12),
    /// then per attribute ID (2), type (2), length (4) and the value's offset (4, from the
    /// start of the code point including its 6-byte header); then the values. Strings are
    /// null-terminated in the server CCSID; integers are 4-byte binary.
    /// </summary>
    public static byte[] EncodeAttributeValues(IEnumerable<KeyValuePair<int, object>> attributes, int ccsid)
    {
        var items = attributes.OrderBy(a => a.Key).Select(a => a.Value switch
        {
            int n => (Id: a.Key, Type: TypeFourByte, Value: BigEndian(n)),
            string s => (Id: a.Key, Type: TypeString, Value: NullTerminated(s, ccsid)),
            _ => throw new ArgumentException($"Unsupported attribute value type {a.Value?.GetType().Name}."),
        }).ToList();

        int headerLength = 4 + 12 * items.Count;
        var data = new byte[headerLength + items.Sum(i => i.Value.Length)];
        BinaryPrimitives.WriteUInt16BigEndian(data.AsSpan(0), (ushort)items.Count);
        BinaryPrimitives.WriteUInt16BigEndian(data.AsSpan(2), 12);
        int entry = 4, value = headerLength;
        foreach (var (id, type, bytes) in items)
        {
            BinaryPrimitives.WriteUInt16BigEndian(data.AsSpan(entry), (ushort)id);
            BinaryPrimitives.WriteUInt16BigEndian(data.AsSpan(entry + 2), type);
            BinaryPrimitives.WriteInt32BigEndian(data.AsSpan(entry + 4), bytes.Length);
            BinaryPrimitives.WriteInt32BigEndian(data.AsSpan(entry + 8), value + 6);
            bytes.CopyTo(data, value);
            entry += 12;
            value += bytes.Length;
        }
        return data;
    }

    /// <summary>Encodes an attribute-ID list: count (2), entry size (2, always 2), the IDs sorted.</summary>
    public static byte[] EncodeAttributeList(IEnumerable<int> ids)
    {
        var sorted = ids.Distinct().OrderBy(i => i).ToArray();
        var data = new byte[4 + 2 * sorted.Length];
        BinaryPrimitives.WriteUInt16BigEndian(data.AsSpan(0), (ushort)sorted.Length);
        BinaryPrimitives.WriteUInt16BigEndian(data.AsSpan(2), 2);
        for (int i = 0; i < sorted.Length; i++)
            BinaryPrimitives.WriteUInt16BigEndian(data.AsSpan(4 + 2 * i), (ushort)sorted[i]);
        return data;
    }

    /// <summary>
    /// Decodes an attribute-value code point body into ID → value (string or int).
    /// Types other than 4-byte integers and strings are skipped.
    /// </summary>
    public static Dictionary<int, object> DecodeAttributeValues(ReadOnlySpan<byte> data, int ccsid)
    {
        var result = new Dictionary<int, object>();
        if (data.Length < 4) return result;
        int count = BinaryPrimitives.ReadUInt16BigEndian(data);
        int size = BinaryPrimitives.ReadUInt16BigEndian(data.Slice(2));
        if (size < 12) return result;
        int entry = 4;
        for (int i = 0; i < count && entry + 12 <= data.Length; i++, entry += size)
        {
            int id = BinaryPrimitives.ReadUInt16BigEndian(data.Slice(entry));
            int type = BinaryPrimitives.ReadUInt16BigEndian(data.Slice(entry + 2));
            int length = BinaryPrimitives.ReadInt32BigEndian(data.Slice(entry + 4));
            int offset = BinaryPrimitives.ReadInt32BigEndian(data.Slice(entry + 8)) - 6;
            if (offset < 0 || length < 0 || offset + length > data.Length) continue;
            var value = data.Slice(offset, length);
            switch (type)
            {
                case 1: // two-byte
                case 2:
                    if (length >= 2) result[id] = (int)BinaryPrimitives.ReadInt16BigEndian(value);
                    break;
                case 3: // four-byte
                case 4:
                    if (length >= 4) result[id] = BinaryPrimitives.ReadInt32BigEndian(value);
                    break;
                case 5: // string
                case 6:
                case 9: // list of strings: nulls between items
                {
                    int end = value.IndexOf((byte)0);
                    if (type == 9)
                    {
                        // Keep it simple: items separated by ':' as JTOpen does.
                        var copy = value.ToArray();
                        for (int k = 0; k < copy.Length - 1; k++)
                            if (copy[k] == 0 && copy[k + 1] != 0) copy[k] = 0x7A;
                        int e = Array.IndexOf(copy, (byte)0);
                        result[id] = CcsidConverter.GetString(ccsid, e < 0 ? copy : copy.AsSpan(0, e));
                    }
                    else
                    {
                        result[id] = CcsidConverter.GetString(ccsid, end < 0 ? value : value.Slice(0, end));
                    }
                    break;
                }
            }
        }
        return result;
    }

    /// <summary>A parsed reply: its object type, return code, more-to-come flag and code points.</summary>
    internal sealed record Reply(ushort ReplyId, int ReturnCode, bool MoreReplies, Dictionary<ushort, byte[]> CodePoints)
    {
        public byte[]? Get(ushort id) => CodePoints.TryGetValue(id, out var d) ? d : null;
    }

    /// <summary>Splits a reply into its template fields and code points.</summary>
    public static Reply ParseReply(byte[] packet)
    {
        if (packet.Length < CodePointOffset)
            throw new InvalidDataException($"Network print reply is too short ({packet.Length} bytes).");
        ushort replyId = BinaryPrimitives.ReadUInt16BigEndian(packet.AsSpan(18));
        uint flags = BinaryPrimitives.ReadUInt32BigEndian(packet.AsSpan(22));
        int rc = BinaryPrimitives.ReadUInt16BigEndian(packet.AsSpan(26));
        int templateLength = BinaryPrimitives.ReadUInt16BigEndian(packet.AsSpan(16));
        var points = new Dictionary<ushort, byte[]>();
        int offset = 20 + templateLength;
        while (offset + 6 <= packet.Length)
        {
            int ll = BinaryPrimitives.ReadInt32BigEndian(packet.AsSpan(offset));
            if (ll < 6 || offset + ll > packet.Length)
                throw new InvalidDataException($"Network print reply has a code point of invalid length {ll} at offset {offset}.");
            ushort id = BinaryPrimitives.ReadUInt16BigEndian(packet.AsSpan(offset + 4));
            points[id] = packet.AsSpan(offset + 6, ll - 6).ToArray();
            offset += ll;
        }
        return new Reply(replyId, rc, (flags & 0x80000000) != 0, points);
    }

    private static byte[] BigEndian(int n)
    {
        var b = new byte[4];
        BinaryPrimitives.WriteInt32BigEndian(b, n);
        return b;
    }

    private static byte[] NullTerminated(string s, int ccsid)
    {
        var text = CcsidConverter.GetBytes(ccsid, s);
        var b = new byte[text.Length + 1];
        text.CopyTo(b, 0);
        return b;
    }
}
