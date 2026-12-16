// This file is a derivative work of JTOpen (DBBaseRequestDS.java).
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 1997-2010 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.
// This file has been modified from the original.

using System.Buffers.Binary;
using SharpSeries.Encoding;

namespace SharpSeries.HostServer;

/// <summary>
/// Builds one database server request: the 20-byte header, the 20-byte template and the
/// LL/CP parameters, in JTOpen DBBaseRequestDS's layout. The template holds the
/// operation result set (ORS) bitmap and the handles the request works on.
/// </summary>
internal sealed class DbRequest
{
    /// <summary>ORS bits: what the reply should carry (JTOpen DBBaseRequestDS.ORS_BITMAP_*).</summary>
    [Flags]
    internal enum Ors : uint
    {
        None = 0,
        ReturnData = 0x80000000,
        MessageId = 0x40000000,
        FirstLevelText = 0x20000000,
        SecondLevelText = 0x10000000,
        DataFormat = 0x08000000,
        ResultData = 0x04000000,
        SqlCa = 0x02000000,
        ServerAttributes = 0x01000000,
        ParameterMarkerFormat = 0x00800000,
        PackageInfo = 0x00100000,
        ExtendedColumnDescriptors = 0x00020000,

        /// <summary>
        /// What every statement request asks for, so a failure can be reported in full:
        /// the message ID and its text, and the SQLCA (SQLCODE, SQLSTATE, row count).
        /// </summary>
        Diagnostics = ReturnData | MessageId | FirstLevelText | SecondLevelText | SqlCa,
    }

    private readonly MemoryStream _buffer = new();
    private int _parameterCount;

    public DbRequest(ushort requestId, Ors ors, int rpbId = 0, int descriptorHandle = 0, ushort serverId = HostServerConnectionManager.DatabaseServerId)
    {
        Span<byte> header = stackalloc byte[40];
        // Envelope: length (patched in ToArray), header ID, server ID, CS instance, correlation, template length, request ID.
        BinaryPrimitives.WriteUInt32BigEndian(header.Slice(0, 4), 0);
        BinaryPrimitives.WriteUInt16BigEndian(header.Slice(6, 2), serverId);
        BinaryPrimitives.WriteUInt32BigEndian(header.Slice(12, 4), 1);
        BinaryPrimitives.WriteUInt16BigEndian(header.Slice(16, 2), 20);
        BinaryPrimitives.WriteUInt16BigEndian(header.Slice(18, 2), requestId);
        // Template: ORS bitmap, reserved, return / fill / based-on ORS handles, RPB handle,
        // parameter marker descriptor handle, parameter count (patched in ToArray).
        BinaryPrimitives.WriteUInt32BigEndian(header.Slice(20, 4), (uint)ors);
        bool returnsData = ors != Ors.None;
        BinaryPrimitives.WriteUInt16BigEndian(header.Slice(28, 2), (ushort)(returnsData ? 1 : 0));
        BinaryPrimitives.WriteUInt16BigEndian(header.Slice(30, 2), (ushort)(returnsData ? 1 : 0));
        BinaryPrimitives.WriteUInt16BigEndian(header.Slice(34, 2), (ushort)rpbId);
        BinaryPrimitives.WriteUInt16BigEndian(header.Slice(36, 2), (ushort)descriptorHandle);
        _buffer.Write(header);
    }

    /// <summary>Adds a parameter: LL (4), code point (2), then <paramref name="data"/>.</summary>
    public DbRequest Add(ushort codePoint, ReadOnlySpan<byte> data)
    {
        Span<byte> ll = stackalloc byte[6];
        BinaryPrimitives.WriteInt32BigEndian(ll, 6 + data.Length);
        BinaryPrimitives.WriteUInt16BigEndian(ll.Slice(4), codePoint);
        _buffer.Write(ll);
        _buffer.Write(data);
        _parameterCount++;
        return this;
    }

    public DbRequest AddByte(ushort codePoint, byte value) => Add(codePoint, [value]);

    public DbRequest AddInt16(ushort codePoint, short value)
    {
        Span<byte> data = stackalloc byte[2];
        BinaryPrimitives.WriteInt16BigEndian(data, value);
        return Add(codePoint, data);
    }

    public DbRequest AddInt32(ushort codePoint, int value)
    {
        Span<byte> data = stackalloc byte[4];
        BinaryPrimitives.WriteInt32BigEndian(data, value);
        return Add(codePoint, data);
    }

    /// <summary>A variable-length string: CCSID (2), byte length (2), then the text in that CCSID.</summary>
    public DbRequest AddText(ushort codePoint, string value, int ccsid = 37)
    {
        byte[] text = CcsidConverter.GetBytes(ccsid, value);
        byte[] data = new byte[4 + text.Length];
        BinaryPrimitives.WriteUInt16BigEndian(data.AsSpan(0, 2), (ushort)ccsid);
        BinaryPrimitives.WriteUInt16BigEndian(data.AsSpan(2, 2), (ushort)text.Length);
        text.CopyTo(data, 4);
        return Add(codePoint, data);
    }

    /// <summary>A 10-character object name (statement, cursor, package), blank padded, CCSID 37.</summary>
    public DbRequest AddName(ushort codePoint, string name) => AddText(codePoint, name.PadRight(10).Substring(0, 10));

    /// <summary>Statement text as UTF-16 (CCSID 13488) with a 4-byte length, code point 0x3831.</summary>
    public DbRequest AddStatementText(string sql)
    {
        byte[] text = System.Text.Encoding.BigEndianUnicode.GetBytes(sql);
        byte[] data = new byte[6 + text.Length];
        BinaryPrimitives.WriteUInt16BigEndian(data.AsSpan(0, 2), 13488);
        BinaryPrimitives.WriteInt32BigEndian(data.AsSpan(2, 4), text.Length);
        text.CopyTo(data, 6);
        return Add(0x3831, data);
    }

    /// <summary>The finished request, with its total length and parameter count filled in.</summary>
    public byte[] ToArray()
    {
        byte[] packet = _buffer.ToArray();
        BinaryPrimitives.WriteInt32BigEndian(packet.AsSpan(0, 4), packet.Length);
        BinaryPrimitives.WriteUInt16BigEndian(packet.AsSpan(38, 2), (ushort)_parameterCount);
        return packet;
    }
}
