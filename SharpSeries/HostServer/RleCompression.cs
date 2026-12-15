// This file is a derivative work of JTOpen (DataStreamCompression.java, DBBaseReplyDS.java).
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 1997-2010 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.
// This file has been modified from the original.

using System.Buffers.Binary;

namespace SharpSeries.HostServer;

/// <summary>
/// The run-length encoding the database host server uses to compress replies (code point
/// 0x3832). In the compressed data, 0x1B 0x1B stands for one 0x1B byte, and 0x1B followed by
/// two bytes and a 2-byte count stands for those two bytes repeated count times; any
/// other byte stands for itself.
/// </summary>
internal static class RleCompression
{
    public const ushort CodePoint = 0x3832;
    public const byte Escape = 0x1B;

    /// <summary>Expands RLE data into <paramref name="destination"/>; returns the bytes written.</summary>
    public static int Decompress(ReadOnlySpan<byte> source, Span<byte> destination)
    {
        int i = 0, j = 0;
        while (i < source.Length)
        {
            byte b = source[i];
            if (b != Escape)
            {
                destination[j++] = b;
                i++;
                continue;
            }
            if (i + 1 >= source.Length)
                throw new InvalidDataException("A compressed reply ends inside an escape sequence.");
            if (source[i + 1] == Escape)
            {
                destination[j++] = Escape;
                i += 2;
                continue;
            }
            if (i + 4 >= source.Length)
                throw new InvalidDataException("A compressed reply ends inside a repeat record.");
            byte r1 = source[i + 1], r2 = source[i + 2];
            int count = BinaryPrimitives.ReadUInt16BigEndian(source.Slice(i + 3, 2));
            if (j + count * 2 > destination.Length)
                throw new InvalidDataException("A compressed reply expands past its stated length.");
            for (int k = 0; k < count; k++)
            {
                destination[j++] = r1;
                destination[j++] = r2;
            }
            i += 5;
        }
        return j;
    }

    /// <summary>Compresses <paramref name="source"/> as the server does (for tests).</summary>
    public static byte[] Compress(ReadOnlySpan<byte> source)
    {
        var output = new List<byte>(source.Length);
        int i = 0;
        while (i < source.Length)
        {
            if (i + 1 < source.Length)
            {
                int run = 1;
                while (i + run * 2 + 1 < source.Length && run < ushort.MaxValue
                    && source[i + run * 2] == source[i] && source[i + run * 2 + 1] == source[i + 1])
                    run++;
                if (run >= 3)
                {
                    output.Add(Escape); output.Add(source[i]); output.Add(source[i + 1]);
                    output.Add((byte)(run >> 8)); output.Add((byte)run);
                    i += run * 2;
                    continue;
                }
            }
            if (source[i] == Escape) output.Add(Escape);
            output.Add(source[i++]);
        }
        return output.ToArray();
    }

    /// <summary>
    /// If <paramref name="reply"/> is RLE compressed (bit 0 of the template's ORS word, then
    /// LL, CP 0x3832 and the expanded length at 40), returns it expanded: the same 40-byte
    /// header and template with its length fixed, then the expanded data. Otherwise returns
    /// <paramref name="reply"/>.
    /// </summary>
    public static byte[] ExpandReply(byte[] reply)
    {
        if (reply.Length < 50 || (reply[24] & 0x80) == 0
            || BinaryPrimitives.ReadUInt16BigEndian(reply.AsSpan(44, 2)) != CodePoint)
            return reply;
        int expandedLength = BinaryPrimitives.ReadInt32BigEndian(reply.AsSpan(46, 4));
        if (expandedLength < 0 || expandedLength > 256 * 1024 * 1024)
            throw new InvalidDataException($"A compressed reply states an expanded length of {expandedLength} bytes.");
        int compressedLength = Math.Min(BinaryPrimitives.ReadInt32BigEndian(reply.AsSpan(40, 4)) - 10, reply.Length - 50);
        var expanded = new byte[40 + expandedLength];
        reply.AsSpan(0, 40).CopyTo(expanded);
        BinaryPrimitives.WriteInt32BigEndian(expanded, expanded.Length);
        expanded[24] &= 0x7F;
        int written = Decompress(reply.AsSpan(50, Math.Max(compressedLength, 0)), expanded.AsSpan(40));
        if (written != expandedLength)
            throw new InvalidDataException($"A compressed reply expanded to {written} bytes, not the {expandedLength} it stated.");
        SharpSeries.Logging.Db2Logger.Trace($"[RLE] Reply expanded from {reply.Length} to {expanded.Length} bytes.");
        return expanded;
    }
}
