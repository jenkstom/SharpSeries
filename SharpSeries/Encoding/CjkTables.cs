// The conversion tables loaded here are JTOpen's (IBM Toolbox for Java: ConvTable*.java,
// ConvTableDoubleMap.java, ConvTableMixedMap.java), extracted by tools/CjkTableGen.
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 1997-2004 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.

using System.Collections.Concurrent;
using System.IO.Compression;

namespace SharpSeries.Encoding;

/// <summary>
/// A single-byte EBCDIC table: the single-byte half of a mixed CCSID, or a single-byte
/// CCSID .NET has no code page for. Unmappable characters encode as 0x3F.
/// </summary>
internal sealed class SingleByteTable
{
    public const byte Substitute = 0x3F;

    public readonly char[] ToUnicode = new char[256];
    public readonly byte[] FromUnicode = new byte[65536];

    internal SingleByteTable(byte[] raw)
    {
        if (raw.Length != 512 + 65536) throw new InvalidDataException("Malformed single-byte conversion table.");
        for (int i = 0; i < 256; i++) ToUnicode[i] = (char)(raw[2 * i] | raw[2 * i + 1] << 8);
        Buffer.BlockCopy(raw, 512, FromUnicode, 0, 65536);
    }
}

/// <summary>
/// A double-byte EBCDIC table (a DBCS CCSID, or the double-byte half of a mixed one),
/// with JTOpen's semantics: unmappable code points decode as U+FFFD and unmappable
/// characters encode as 0xFEFE. Some code points decode to more than one UTF-16 unit
/// (surrogate pairs and combining sequences, JTOpen's surrogate/triple/quad maps); the
/// encoder matches those sequences longest first, as JTOpen does.
/// </summary>
internal sealed class DoubleByteTable
{
    public const ushort Substitute = 0xFEFE;

    private readonly char[] _toUnicode;
    private readonly char[] _fromUnicode;
    private readonly Dictionary<int, string> _sequences = new();
    private readonly Dictionary<string, char> _sequenceCodes = new(StringComparer.Ordinal);
    private readonly HashSet<string> _sequencePrefixes = new(StringComparer.Ordinal);
    private readonly bool[] _startsSequence = new bool[65536];

    /// <summary>Longest multi-unit sequence one double-byte code point maps to (1 if none).</summary>
    public int MaxSequenceLength { get; } = 1;

    internal DoubleByteTable(byte[] raw)
    {
        if (raw.Length < 4 * 65536 + 4) throw new InvalidDataException("Malformed double-byte conversion table.");
        _toUnicode = FromPlanes(raw, 0);
        _fromUnicode = FromPlanes(raw, 2 * 65536);
        int pos = 4 * 65536;
        int count = ReadInt32(raw, pos);
        pos += 4;
        for (int i = 0; i < count; i++)
        {
            int code = raw[pos] | raw[pos + 1] << 8;
            int length = raw[pos + 2];
            pos += 3;
            var chars = new char[length];
            for (int j = 0; j < length; j++, pos += 2) chars[j] = (char)(raw[pos] | raw[pos + 1] << 8);
            string sequence = new(chars);
            _sequences[code] = sequence;
            // Several codes can decode to the same text (1399 has seven that give
            // U+FFFD U+FFFD); like JTOpen, encode to the lowest. The table is in code order.
            if (!_sequenceCodes.ContainsKey(sequence)) _sequenceCodes[sequence] = (char)code;
            _startsSequence[sequence[0]] = true;
            for (int p = 1; p < length; p++) _sequencePrefixes.Add(sequence.Substring(0, p));
            if (length > MaxSequenceLength) MaxSequenceLength = length;
        }
        if (pos != raw.Length) throw new InvalidDataException("Malformed double-byte conversion table.");
    }

    // Undoes the generator's delta-coded byte planes (see DumpCjkTables.planes).
    private static char[] FromPlanes(byte[] raw, int offset)
    {
        var map = new char[65536];
        int value = 0;
        for (int i = 0; i < 65536; i++)
        {
            value = (value + (raw[offset + i] | raw[offset + 65536 + i] << 8)) & 0xFFFF;
            map[i] = (char)value;
        }
        return map;
    }

    private static int ReadInt32(byte[] b, int p) => b[p] | b[p + 1] << 8 | b[p + 2] << 16 | b[p + 3] << 24;

    /// <summary>
    /// Decodes one double-byte code point into <paramref name="destination"/> (when not
    /// null) at <paramref name="index"/>; returns the number of UTF-16 units it produces.
    /// </summary>
    public int Decode(int code, char[]? destination, int index)
    {
        char c = _toUnicode[code];
        // JTOpen marks code points with a multi-unit mapping with 0xD800-0xD802.
        if (c is >= '\uD800' and <= '\uD802')
        {
            if (_sequences.TryGetValue(code, out var sequence))
            {
                if (destination != null) sequence.CopyTo(0, destination, index, sequence.Length);
                return sequence.Length;
            }
            c = '�';
        }
        if (destination != null) destination[index] = c;
        return 1;
    }

    /// <summary>
    /// True when the text from <paramref name="index"/> to its end could be the start of a
    /// longer sequence (so an encoder that may get more input should wait for it).
    /// </summary>
    public bool MayContinue(ReadOnlySpan<char> text, int index)
    {
        int remaining = text.Length - index;
        if (remaining == 1 && char.IsHighSurrogate(text[index])) return true;
        return remaining < MaxSequenceLength && _sequencePrefixes.Contains(text.Slice(index).ToString());
    }

    /// <summary>
    /// Encodes the character (or sequence) at <paramref name="index"/>. Returns the
    /// double-byte code point, or <see cref="Substitute"/>; <paramref name="consumed"/>
    /// is the number of UTF-16 units used (more than one for a surrogate pair or a
    /// combining sequence).
    /// </summary>
    public ushort Encode(ReadOnlySpan<char> text, int index, out int consumed)
    {
        char c = text[index];
        if (MaxSequenceLength > 1 && _startsSequence[c])
        {
            for (int length = Math.Min(MaxSequenceLength, text.Length - index); length >= 2; length--)
            {
                if (_sequenceCodes.TryGetValue(text.Slice(index, length).ToString(), out char code))
                {
                    consumed = length;
                    return code;
                }
            }
        }
        if (char.IsHighSurrogate(c))
        {
            // An unmapped surrogate pair is one character: one substitution character.
            consumed = index + 1 < text.Length && char.IsLowSurrogate(text[index + 1]) ? 2 : 1;
            return Substitute;
        }
        consumed = 1;
        return _fromUnicode[c];
    }
}

/// <summary>Loads the embedded conversion tables on first use and keeps them.</summary>
internal static class CjkTables
{
    private static readonly ConcurrentDictionary<string, Lazy<object>> Cache = new();

    public static SingleByteTable Single(int id) => (SingleByteTable)Load("s" + id, raw => new SingleByteTable(raw));

    public static DoubleByteTable Double(int id) => (DoubleByteTable)Load("d" + id, raw => new DoubleByteTable(raw));

    private static object Load(string name, Func<byte[], object> create)
        => Cache.GetOrAdd(name, n => new Lazy<object>(() => create(ReadResource(n)))).Value;

    private static byte[] ReadResource(string name)
    {
        string resource = $"SharpSeries.Encoding.Tables.{name}.bin";
        using var stream = typeof(CjkTables).Assembly.GetManifestResourceStream(resource)
            ?? throw new InvalidOperationException($"Conversion table resource '{resource}' is missing.");
        using var inflate = new DeflateStream(stream, CompressionMode.Decompress);
        using var buffer = new MemoryStream();
        inflate.CopyTo(buffer);
        return buffer.ToArray();
    }
}
