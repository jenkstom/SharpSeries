// This file is a derivative work of JTOpen (RCExchangeAttributesRequestDataStream.java,
// RCExchangeAttributesReplyDataStream.java, RCRunCommandRequestDataStream.java,
// RCRunCommandReplyDataStream.java, RCCallProgramRequestDataStream.java,
// RCCallProgramReplyDataStream.java, RemoteCommandImplRemote.java,
// AS400ImplRemote.parseMessage, DataStreamCompression.java).
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 1997-2024 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.
// This file has been modified from the original.

using System.Buffers.Binary;
using SharpSeries.Commands;
using SharpSeries.Encoding;

namespace SharpSeries.HostServer;

/// <summary>
/// Builds requests for, and parses replies from, the IBM i remote command host server
/// (QZRCSRVS, service "as-rmtcmd", server ID 0xE008). Layouts are ported from JTOpen's
/// RC*DataStream classes: each request is the 20-byte host-server header, a small
/// template and LL/CP blocks (command text 0x1101/0x1104, program parameters 0x1103).
/// </summary>
internal static class RemoteCommandExecutor
{
    /// <summary>Host-server identifier of the remote command server. See JTOpen AS400Server.getServerId().</summary>
    public const ushort RemoteCommandServerId = 0xE008;

    /// <summary>Request IDs.</summary>
    public const ushort ExchangeAttributesRequestId = 0x1001, RunCommandRequestId = 0x1002, CallProgramRequestId = 0x1003;

    /// <summary>Reply IDs. A failed program call may answer with 0x9003 (same layout as 0x8003).</summary>
    public const ushort ExchangeAttributesReplyId = 0x8001, RunCommandReplyId = 0x8002, CallProgramReplyId = 0x8003, CallProgramFailureReplyId = 0x9003;

    /// <summary>Return codes that mean "processed" (possibly with a warning).</summary>
    public const int RcSuccess = 0x0000, RcCommandFailed = 0x0400, RcProgramNotResolved = 0x0500, RcProgramFailed = 0x0501;

    // LL/CP code points.
    private const ushort CommandTextCodePoint = 0x1101;       // command in the job CCSID
    private const ushort ParameterCodePoint = 0x1103;
    private const ushort CommandTextCcsidCodePoint = 0x1104;  // CCSID + command (level 10+)

    // RLE escape byte of the program call data stream compression.
    private const byte RleEscape = 0x1B;

    /// <summary>
    /// Formats the exchange attributes request, the first request on a new server job:
    /// client CCSID, NLV (four digits, e.g. "2924" for English) and client version 1.
    /// </summary>
    public static byte[] BuildExchangeAttributes(int clientCcsid, string nlv)
    {
        if (nlv == null || nlv.Length != 4 || !nlv.All(char.IsAsciiDigit))
            throw new ArgumentException("The NLV must be four digits, e.g. 2924.", nameof(nlv));

        byte[] packet = new byte[34];
        HostServerSessionBase.WriteHostServerEnvelope(packet, RemoteCommandServerId, 34, templateLength: 14, ExchangeAttributesRequestId, correlation: 0);
        BinaryPrimitives.WriteInt32BigEndian(packet.AsSpan(20, 4), clientCcsid);
        for (int i = 0; i < 4; i++)
            packet[24 + i] = (byte)(nlv[i] | 0xF0); // '2' (0x32) -> EBCDIC 0xF2
        BinaryPrimitives.WriteInt32BigEndian(packet.AsSpan(28, 4), 1); // client version
        // Bytes 32-33: client data stream level, 0.
        return packet;
    }

    /// <summary>The fields of an exchange attributes reply.</summary>
    internal readonly record struct ExchangeAttributesReply(int ReturnCode, int Ccsid, int DataStreamLevel);

    /// <summary>Parses an exchange attributes reply: RC at 20, server job CCSID at 22, data stream level at 34.</summary>
    public static ExchangeAttributesReply ParseExchangeAttributesReply(byte[] reply)
    {
        if (reply.Length < 22) throw new InvalidDataException($"Exchange attributes reply is too short ({reply.Length} bytes).");
        int rc = BinaryPrimitives.ReadUInt16BigEndian(reply.AsSpan(20, 2));
        int ccsid = reply.Length >= 26 ? BinaryPrimitives.ReadInt32BigEndian(reply.AsSpan(22, 4)) : 0;
        int level = reply.Length >= 36 ? BinaryPrimitives.ReadUInt16BigEndian(reply.AsSpan(34, 2)) : 0;
        return new ExchangeAttributesReply(rc, ccsid, level);
    }

    /// <summary>
    /// The message count byte sent with a request for a <see cref="MessageOption"/> at a
    /// server data stream level: levels below 7 lack "all", level 10 uses 3/4 (messages
    /// with help text) and level 11 and later 5/6 (extended message format).
    /// </summary>
    public static byte MessageCountFor(MessageOption option, int dataStreamLevel)
    {
        int count = (int)option;
        if (dataStreamLevel < 7 && option == MessageOption.All) count = (int)MessageOption.UpTo10;
        if (dataStreamLevel >= 10 && dataStreamLevel < 11)
        {
            if (count == (int)MessageOption.UpTo10) count = 3;
            else if (count == (int)MessageOption.All) count = 4;
        }
        if (dataStreamLevel >= 11)
        {
            if (count == (int)MessageOption.UpTo10) count = 5;
            else if (count == (int)MessageOption.All) count = 6;
        }
        return (byte)count;
    }

    /// <summary>
    /// Formats a run command request. From data stream level 10 the command goes as
    /// UTF-16 (CCSID 1200) in a 0x1104 block that names its CCSID; before that, in the
    /// server job's CCSID in a 0x1101 block.
    /// </summary>
    public static byte[] BuildRunCommand(string command, int dataStreamLevel, MessageOption option, int jobCcsid)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(command);
        bool unicode = dataStreamLevel >= 10;
        byte[] text = unicode ? System.Text.Encoding.BigEndianUnicode.GetBytes(command) : CcsidConverter.GetBytes(jobCcsid, command);
        int header = unicode ? 31 : 27;
        byte[] packet = new byte[header + text.Length];
        HostServerSessionBase.WriteHostServerEnvelope(packet, RemoteCommandServerId, (uint)packet.Length, templateLength: 1, RunCommandRequestId, correlation: 0);
        packet[20] = MessageCountFor(option, dataStreamLevel);
        if (unicode)
        {
            BinaryPrimitives.WriteInt32BigEndian(packet.AsSpan(21, 4), 10 + text.Length);
            BinaryPrimitives.WriteUInt16BigEndian(packet.AsSpan(25, 2), CommandTextCcsidCodePoint);
            BinaryPrimitives.WriteInt32BigEndian(packet.AsSpan(27, 4), 1200);
        }
        else
        {
            BinaryPrimitives.WriteInt32BigEndian(packet.AsSpan(21, 4), 6 + text.Length);
            BinaryPrimitives.WriteUInt16BigEndian(packet.AsSpan(25, 2), CommandTextCodePoint);
        }
        text.CopyTo(packet, header);
        return packet;
    }

    /// <summary>
    /// Formats a call program request: program and library (10 bytes each, job CCSID,
    /// space padded), message count, parameter count, then one 0x1103 block per parameter
    /// (LL, CP, buffer length, usage, input data with trailing zeros dropped).
    /// </summary>
    /// <remarks>
    /// Usage codes follow JTOpen: input 11, output 22 (output may come back RLE
    /// compressed), input/output 13, or 33 from data stream level 5, null 255 (sent as
    /// input 1 below level 6). Input data is never compressed.
    /// </remarks>
    public static byte[] BuildCallProgram(string library, string program, IReadOnlyList<ProgramParameter> parameters, int dataStreamLevel, MessageOption option, int jobCcsid)
    {
        ArgumentNullException.ThrowIfNull(parameters);
        if (parameters.Count > ushort.MaxValue) throw new ArgumentException("Too many parameters.", nameof(parameters));

        var lengths = new int[parameters.Count];
        var usages = new int[parameters.Count];
        int total = 43;
        for (int i = 0; i < parameters.Count; i++)
        {
            var p = parameters[i] ?? throw new ArgumentException($"Parameter {i} is null.", nameof(parameters));
            switch (p.Usage)
            {
                case ParameterUsage.Output:
                    usages[i] = 22;
                    break;
                case ParameterUsage.Null:
                    usages[i] = dataStreamLevel < 6 ? 1 : 0xFF;
                    break;
                default:
                    byte[] input = p.InputData!;
                    int length = input.Length;
                    while (length > 0 && input[length - 1] == 0) length--; // the server zero-fills the rest
                    lengths[i] = length;
                    usages[i] = p.Usage == ParameterUsage.InputOutput && dataStreamLevel >= 5 ? 33 : (int)p.Usage + 10;
                    break;
            }
            total += 12 + lengths[i];
        }

        byte[] packet = new byte[total];
        HostServerSessionBase.WriteHostServerEnvelope(packet, RemoteCommandServerId, (uint)total, templateLength: 23, CallProgramRequestId, correlation: 0);
        WriteName(packet.AsSpan(20, 10), program, jobCcsid);
        WriteName(packet.AsSpan(30, 10), library, jobCcsid);
        packet[40] = MessageCountFor(option, dataStreamLevel);
        BinaryPrimitives.WriteUInt16BigEndian(packet.AsSpan(41, 2), (ushort)parameters.Count);

        int offset = 43;
        for (int i = 0; i < parameters.Count; i++)
        {
            var p = parameters[i];
            BinaryPrimitives.WriteInt32BigEndian(packet.AsSpan(offset, 4), lengths[i] + 12);
            BinaryPrimitives.WriteUInt16BigEndian(packet.AsSpan(offset + 4, 2), ParameterCodePoint);
            BinaryPrimitives.WriteInt32BigEndian(packet.AsSpan(offset + 6, 4), p.MaxLength);
            BinaryPrimitives.WriteUInt16BigEndian(packet.AsSpan(offset + 10, 2), (ushort)usages[i]);
            if (lengths[i] > 0) p.InputData.AsSpan(0, lengths[i]).CopyTo(packet.AsSpan(offset + 12));
            offset += 12 + lengths[i];
        }
        return packet;
    }

    /// <summary>
    /// Writes an object name for a request template: upper-cased unless quoted, space
    /// padded to the field, in <paramref name="ccsid"/>.
    /// </summary>
    internal static void WriteName(Span<byte> field, string name, int ccsid)
    {
        if (string.IsNullOrWhiteSpace(name)) throw new ArgumentException("Object names cannot be blank.", nameof(name));
        string value = name.Trim();
        if (!value.StartsWith('"')) value = value.ToUpperInvariant();
        byte[] bytes = CcsidConverter.GetBytes(ccsid, value);
        if (bytes.Length > field.Length)
            throw new ArgumentException($"'{name}' is longer than {field.Length} characters.", nameof(name));
        field.Fill(CcsidConverter.GetBytes(ccsid, " ")[0]);
        bytes.CopyTo(field);
    }

    /// <summary>The return code of a run command or call program reply (bytes 20-21).</summary>
    public static int GetReturnCode(byte[] reply)
        => reply.Length >= 22 ? BinaryPrimitives.ReadUInt16BigEndian(reply.AsSpan(20, 2))
                              : throw new InvalidDataException($"Remote command reply is too short ({reply.Length} bytes).");

    /// <summary>
    /// Parses the message list of a run command or failed call program reply: a count at
    /// 22, then one LL/CP block per message from 24. Three layouts exist: 0x1106 (level
    /// 10, with help text), 0x1107 (level 11, extended) and the original fixed layout.
    /// Text is decoded with the server job's CCSID, as JTOpen does.
    /// </summary>
    public static List<HostMessage> ParseMessages(byte[] reply, int jobCcsid)
    {
        var messages = new List<HostMessage>();
        if (reply.Length < 24) return messages;
        int count = BinaryPrimitives.ReadUInt16BigEndian(reply.AsSpan(22, 2));
        int offset = 24;
        for (int i = 0; i < count; i++)
        {
            if (offset + 6 > reply.Length) throw new InvalidDataException($"Message {i + 1} of {count} lies beyond the end of the reply.");
            int ll = BinaryPrimitives.ReadInt32BigEndian(reply.AsSpan(offset, 4));
            if (ll < 6 || offset + ll > reply.Length) throw new InvalidDataException($"Message {i + 1} declares an invalid length of {ll} bytes.");
            var block = new Reader(reply, offset + 6, offset + ll, jobCcsid);
            messages.Add(reply[offset + 5] switch
            {
                0x06 => ParseMessage1106(block),
                0x07 => ParseMessage1107(block),
                _ => ParseLegacyMessage(block),
            });
            offset += ll;
        }
        return messages;
    }

    // AS400ImplRemote.parseMessage.
    private static HostMessage ParseMessage1106(Reader r)
    {
        r.Skip(8); // text CCSID, substitution data CCSID
        int severity = r.UInt16();
        var type = r.TypeField(r.Int32());
        string id = r.Text(r.Int32());
        string file = r.Text(r.Int32()).Trim();
        string library = r.Text(r.Int32()).Trim();
        string text = r.Text(r.Int32());
        byte[] substitution = r.Bytes(r.Int32());
        string help = r.Text(r.Int32());
        return new HostMessage
        {
            Id = id.Trim(), Type = type, Severity = severity, MessageFile = file, MessageLibrary = library,
            Text = text.TrimEnd(), SubstitutionData = substitution, SecondLevelText = help.TrimEnd(),
        };
    }

    // RemoteCommandImplRemote.parseMessages, code point 0x1107.
    private static HostMessage ParseMessage1107(Reader r)
    {
        int severityLength = r.Int32();
        int severity = r.Int32();
        r.Skip(severityLength - 4);
        string id = r.Text(r.Int32());
        var type = r.TypeField(r.Int32());
        byte[] key = r.Bytes(r.Int32());
        string file = r.Text(r.Int32()).Trim();
        r.Skip(r.Int32()); // message file library specified
        string library = r.Text(r.Int32()).Trim(); // message file library used
        for (int i = 0; i < 9; i++) r.Skip(r.Int32()); // sending job, user, number, program, instruction, date, time, receiving program, instruction
        r.Skip(r.Int32()); // sending type
        r.Skip(r.Int32()); // receiving type
        r.Int32(); r.Skip(4); // text CCSID conversion status
        r.Int32(); r.Skip(4); // data CCSID conversion status
        r.Skip(r.Int32()); // alert option
        r.Int32(); r.Skip(4); // text CCSID
        r.Int32(); r.Skip(4); // substitution data CCSID
        byte[] substitution = r.Bytes(r.Int32());
        string text = r.Text(r.Int32());
        string help = r.Text(r.Int32());
        return new HostMessage
        {
            Id = id.Trim(), Type = type, Severity = severity, Key = key.Length > 0 ? key : null, MessageFile = file, MessageLibrary = library,
            Text = text.TrimEnd(), SubstitutionData = substitution, SecondLevelText = help.TrimEnd(),
        };
    }

    // The fixed layout of data stream levels below 10: ID(7) type(2) severity(2) file(10)
    // library(10) substitution length(2) text length(2) substitution data, text.
    private static HostMessage ParseLegacyMessage(Reader r)
    {
        string id = r.Text(7);
        var type = r.TypeField(2);
        int severity = r.UInt16();
        string file = r.Text(10).Trim();
        string library = r.Text(10).Trim();
        int substitutionLength = r.UInt16();
        int textLength = r.UInt16();
        byte[] substitution = r.Bytes(substitutionLength);
        string text = r.Text(textLength);
        return new HostMessage
        {
            Id = id.Trim(), Type = type, Severity = severity, MessageFile = file, MessageLibrary = library,
            Text = text.TrimEnd(), SubstitutionData = substitution,
        };
    }

    /// <summary>
    /// Extracts the output of each output and input/output parameter from a successful
    /// call program reply: one block per such parameter from byte 24 (LL, CP, output
    /// length, usage, data), RLE-decompressed when the usage is 22 or 23. Entries for
    /// other parameters are null.
    /// </summary>
    public static byte[]?[] ParseCallProgramOutput(byte[] reply, IReadOnlyList<ProgramParameter> parameters)
    {
        var output = new byte[]?[parameters.Count];
        int offset = 24;
        for (int i = 0; i < parameters.Count; i++)
        {
            if (parameters[i].OutputLength <= 0) continue;
            if (offset + 12 > reply.Length) throw new InvalidDataException($"The output of parameter {i} lies beyond the end of the reply.");
            int ll = BinaryPrimitives.ReadInt32BigEndian(reply.AsSpan(offset, 4));
            int outputLength = BinaryPrimitives.ReadInt32BigEndian(reply.AsSpan(offset + 6, 4));
            int usage = BinaryPrimitives.ReadUInt16BigEndian(reply.AsSpan(offset + 10, 2));
            if (ll < 12 || offset + ll > reply.Length || outputLength < 0)
                throw new InvalidDataException($"The output block of parameter {i} declares an invalid length.");

            var data = reply.AsSpan(offset + 12, ll - 12);
            byte[] value = new byte[Math.Max(outputLength, 0)];
            if (usage is 22 or 23)
                DecompressRle(data, value);
            else
                data.Slice(0, Math.Min(data.Length, value.Length)).CopyTo(value);
            // The caller asked for OutputLength bytes; the server returns the buffer it was given.
            output[i] = value.Length == parameters[i].OutputLength ? value : Resize(value, parameters[i].OutputLength);
            offset += ll;
        }
        return output;
    }

    private static byte[] Resize(byte[] value, int length)
    {
        var result = new byte[length];
        value.AsSpan(0, Math.Min(length, value.Length)).CopyTo(result);
        return result;
    }

    /// <summary>
    /// Expands JTOpen's run-length encoding into <paramref name="destination"/>: 0x1B 0x1B
    /// is a literal 0x1B; 0x1B, a 2-byte pattern and a 2-byte count repeat the pattern;
    /// any other byte is itself.
    /// </summary>
    public static void DecompressRle(ReadOnlySpan<byte> source, Span<byte> destination)
    {
        int i = 0, j = 0;
        while (i < source.Length)
        {
            if (source[i] != RleEscape)
            {
                Put(destination, ref j, source[i++]);
                continue;
            }
            if (i + 1 >= source.Length) throw new InvalidDataException("Compressed parameter data ends with an escape byte.");
            if (source[i + 1] == RleEscape)
            {
                Put(destination, ref j, RleEscape);
                i += 2;
                continue;
            }
            if (i + 4 >= source.Length) throw new InvalidDataException("Compressed parameter data ends inside a repeat record.");
            byte b1 = source[i + 1], b2 = source[i + 2];
            int count = (source[i + 3] << 8) | source[i + 4];
            for (int k = 0; k < count; k++)
            {
                Put(destination, ref j, b1);
                Put(destination, ref j, b2);
            }
            i += 5;
        }
    }

    private static void Put(Span<byte> destination, ref int index, byte value)
    {
        if (index >= destination.Length) throw new InvalidDataException("Compressed parameter data expands beyond the parameter's length.");
        destination[index++] = value;
    }

    /// <summary>Bounds-checked sequential reader over one message block.</summary>
    private sealed class Reader(byte[] data, int start, int end, int ccsid)
    {
        private int _offset = start;

        private ReadOnlySpan<byte> Take(int count)
        {
            if (count < 0 || _offset + count > end)
                throw new InvalidDataException("A message in the remote command reply is truncated or malformed.");
            var span = data.AsSpan(_offset, count);
            _offset += count;
            return span;
        }

        public void Skip(int count) => Take(count);
        public int Int32() => BinaryPrimitives.ReadInt32BigEndian(Take(4));
        public int UInt16() => BinaryPrimitives.ReadUInt16BigEndian(Take(2));
        public byte[] Bytes(int count) => Take(count).ToArray();
        public string Text(int count) => count == 0 ? "" : CcsidConverter.GetString(ccsid, Take(count));

        // Two EBCDIC digits, e.g. "15" for escape.
        public HostMessageType TypeField(int count)
        {
            var span = Take(count);
            return span.Length >= 2 ? (HostMessageType)((span[0] & 0x0F) * 10 + (span[1] & 0x0F)) : HostMessageType.Unknown;
        }
    }
}
