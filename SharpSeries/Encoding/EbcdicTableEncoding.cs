// This file is a derivative work of JTOpen (ConvTableSingleMap.java,
// ConvTableDoubleMap.java, ConvTableMixedMap.java).
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 1997-2004 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.
// This file has been modified from the original.

namespace SharpSeries.Encoding;

/// <summary>
/// Base of the table-driven EBCDIC encodings (single-byte, double-byte and mixed CCSIDs
/// that .NET has no code page for). Unmappable characters become the CCSID's substitution
/// character (0x3F single-byte, 0xFEFE double-byte) and unmappable bytes become U+FFFD;
/// there is no best-fit mapping and the encoder/decoder fallbacks are not used.
/// </summary>
/// <remarks>
/// The <see cref="System.Text.Decoder"/> and <see cref="System.Text.Encoder"/> these
/// return keep state across calls: a mixed decoder remembers whether it is between SO
/// (0x0E) and SI (0x0F) and a half-received double-byte character; an encoder remembers
/// a shift-out it has not yet closed and a trailing high surrogate (or start of a
/// combining sequence) that may combine with the next buffer.
/// </remarks>
internal abstract class EbcdicTableEncoding : System.Text.Encoding
{
    protected const byte ShiftOut = 0x0E, ShiftIn = 0x0F;

    private readonly string _name;

    protected EbcdicTableEncoding(int ccsid) : base(ccsid)
    {
        Ccsid = ccsid;
        _name = "IBM-" + ccsid;
    }

    public int Ccsid { get; }

    public override string EncodingName => _name;
    public override string WebName => _name.ToLowerInvariant();
    public override string HeaderName => WebName;
    public override string BodyName => WebName;
    public override bool IsSingleByte => false;

    // ---- Conversion state carried by Decoder/Encoder between calls ----

    internal struct DecodeState
    {
        public bool InDouble;   // between SO and SI (mixed) - always true for pure DBCS
        public int Lead;        // first byte of a double-byte character, or -1
    }

    internal struct EncodeState
    {
        public bool InDouble;   // an SO has been written and not yet closed by SI
        public string? Pending; // trailing text held back until more input arrives
    }

    internal abstract DecodeState InitialDecodeState { get; }

    /// <summary>
    /// Decodes <paramref name="bytes"/>; writes to <paramref name="chars"/> from
    /// <paramref name="index"/> when it is not null (else only counts). Returns the number
    /// of chars. With <paramref name="flush"/>, an incomplete character becomes U+FFFD.
    /// </summary>
    internal abstract int Decode(ReadOnlySpan<byte> bytes, char[]? chars, int index, ref DecodeState state, bool flush);

    /// <summary>
    /// Encodes <paramref name="text"/>; writes to <paramref name="bytes"/> from
    /// <paramref name="index"/> when it is not null (else only counts). Returns the number
    /// of bytes. With <paramref name="flush"/>, held-back text is encoded and a mixed
    /// encoding closes an open shift-out.
    /// </summary>
    internal abstract int Encode(ReadOnlySpan<char> text, byte[]? bytes, int index, ref EncodeState state, bool flush);

    protected static void Put(byte[]? bytes, int index, byte value)
    {
        if (bytes == null) return;
        if ((uint)index >= (uint)bytes.Length)
            throw new ArgumentException("The output byte buffer is too small.", nameof(bytes));
        bytes[index] = value;
    }

    protected static void Put(char[]? chars, int index, char value)
    {
        if (chars == null) return;
        if ((uint)index >= (uint)chars.Length)
            throw new ArgumentException("The output char buffer is too small.", nameof(chars));
        chars[index] = value;
    }

    protected static void CheckRoom(char[]? chars, int index, int count)
    {
        if (chars != null && index + count > chars.Length)
            throw new ArgumentException("The output char buffer is too small.", nameof(chars));
    }

    // Prepends text an encoder held back from its previous call.
    protected static ReadOnlySpan<char> WithPending(string? pending, ReadOnlySpan<char> text)
        => pending == null ? text : (pending + text.ToString()).AsSpan();

    // ---- System.Text.Encoding ----

    public override int GetByteCount(char[] chars, int index, int count)
    {
        CheckArgs(chars, index, count);
        var state = new EncodeState();
        return Encode(chars.AsSpan(index, count), null, 0, ref state, flush: true);
    }

    public override int GetBytes(char[] chars, int charIndex, int charCount, byte[] bytes, int byteIndex)
    {
        CheckArgs(chars, charIndex, charCount);
        CheckArgs(bytes, byteIndex, 0);
        var state = new EncodeState();
        return Encode(chars.AsSpan(charIndex, charCount), bytes, byteIndex, ref state, flush: true);
    }

    public override int GetCharCount(byte[] bytes, int index, int count)
    {
        CheckArgs(bytes, index, count);
        var state = InitialDecodeState;
        return Decode(bytes.AsSpan(index, count), null, 0, ref state, flush: true);
    }

    public override int GetChars(byte[] bytes, int byteIndex, int byteCount, char[] chars, int charIndex)
    {
        CheckArgs(bytes, byteIndex, byteCount);
        CheckArgs(chars, charIndex, 0);
        var state = InitialDecodeState;
        return Decode(bytes.AsSpan(byteIndex, byteCount), chars, charIndex, ref state, flush: true);
    }

    // Worst case: every character shifts (SO + 2 bytes, or SI + 1 byte), plus a final SI
    // and up to three held-back characters.
    public override int GetMaxByteCount(int charCount)
        => charCount < 0 ? throw new ArgumentOutOfRangeException(nameof(charCount)) : checked((charCount + 4) * 3);

    // Worst case: a double-byte character that maps to four UTF-16 units, plus U+FFFD for
    // an incomplete trailing character.
    public override int GetMaxCharCount(int byteCount)
        => byteCount < 0 ? throw new ArgumentOutOfRangeException(nameof(byteCount)) : checked(byteCount * 2 + 4);

    public override System.Text.Decoder GetDecoder() => new TableDecoder(this);

    public override System.Text.Encoder GetEncoder() => new TableEncoder(this);

    private static void CheckArgs<T>(T[] array, int index, int count)
    {
        if (array == null) throw new ArgumentNullException(nameof(array));
        if (index < 0 || count < 0 || index > array.Length - count)
            throw new ArgumentOutOfRangeException(nameof(index));
    }

    private sealed class TableDecoder : System.Text.Decoder
    {
        private readonly EbcdicTableEncoding _encoding;
        private DecodeState _state;

        public TableDecoder(EbcdicTableEncoding encoding)
        {
            _encoding = encoding;
            _state = encoding.InitialDecodeState;
        }

        public override void Reset() => _state = _encoding.InitialDecodeState;

        public override int GetCharCount(byte[] bytes, int index, int count) => GetCharCount(bytes, index, count, flush: false);

        public override int GetCharCount(byte[] bytes, int index, int count, bool flush)
        {
            CheckArgs(bytes, index, count);
            var copy = _state;
            return _encoding.Decode(bytes.AsSpan(index, count), null, 0, ref copy, flush);
        }

        public override int GetChars(byte[] bytes, int byteIndex, int byteCount, char[] chars, int charIndex)
            => GetChars(bytes, byteIndex, byteCount, chars, charIndex, flush: false);

        public override int GetChars(byte[] bytes, int byteIndex, int byteCount, char[] chars, int charIndex, bool flush)
        {
            CheckArgs(bytes, byteIndex, byteCount);
            CheckArgs(chars, charIndex, 0);
            int n = _encoding.Decode(bytes.AsSpan(byteIndex, byteCount), chars, charIndex, ref _state, flush);
            if (flush) _state = _encoding.InitialDecodeState;
            return n;
        }
    }

    private sealed class TableEncoder : System.Text.Encoder
    {
        private readonly EbcdicTableEncoding _encoding;
        private EncodeState _state;

        public TableEncoder(EbcdicTableEncoding encoding) => _encoding = encoding;

        public override void Reset() => _state = default;

        public override int GetByteCount(char[] chars, int index, int count, bool flush)
        {
            CheckArgs(chars, index, count);
            var copy = _state;
            return _encoding.Encode(chars.AsSpan(index, count), null, 0, ref copy, flush);
        }

        public override int GetBytes(char[] chars, int charIndex, int charCount, byte[] bytes, int byteIndex, bool flush)
        {
            CheckArgs(chars, charIndex, charCount);
            CheckArgs(bytes, byteIndex, 0);
            int n = _encoding.Encode(chars.AsSpan(charIndex, charCount), bytes, byteIndex, ref _state, flush);
            if (flush) _state = default;
            return n;
        }
    }
}

/// <summary>A single-byte EBCDIC CCSID from JTOpen's tables (one with no .NET code page).</summary>
internal sealed class SingleByteEbcdicEncoding : EbcdicTableEncoding
{
    private readonly SingleByteTable _table;

    public SingleByteEbcdicEncoding(int ccsid, SingleByteTable table) : base(ccsid) => _table = table;

    public override bool IsSingleByte => true;

    internal override DecodeState InitialDecodeState => new() { Lead = -1 };

    internal override int Decode(ReadOnlySpan<byte> bytes, char[]? chars, int index, ref DecodeState state, bool flush)
    {
        CheckRoom(chars, index, bytes.Length);
        if (chars != null)
            for (int i = 0; i < bytes.Length; i++) chars[index + i] = _table.ToUnicode[bytes[i]];
        return bytes.Length;
    }

    internal override int Encode(ReadOnlySpan<char> text, byte[]? bytes, int index, ref EncodeState state, bool flush)
    {
        int start = index;
        // One byte per UTF-16 unit; a surrogate pair becomes two substitutes, as in JTOpen.
        for (int i = 0; i < text.Length; i++)
            Put(bytes, index++, _table.FromUnicode[text[i]]);
        return index - start;
    }
}

/// <summary>
/// A pure double-byte EBCDIC CCSID (GRAPHIC / VARGRAPHIC / DBCLOB data, e.g. 300, 835,
/// 837, 4396, 16684): two bytes per character, no shift bytes.
/// </summary>
internal sealed class DoubleByteEbcdicEncoding : EbcdicTableEncoding
{
    private readonly DoubleByteTable _table;

    public DoubleByteEbcdicEncoding(int ccsid, DoubleByteTable table) : base(ccsid) => _table = table;

    internal override DecodeState InitialDecodeState => new() { InDouble = true, Lead = -1 };

    internal override int Decode(ReadOnlySpan<byte> bytes, char[]? chars, int index, ref DecodeState state, bool flush)
    {
        int start = index;
        foreach (byte b in bytes)
        {
            if (state.Lead < 0) { state.Lead = b; continue; }
            int n = _table.Decode(state.Lead << 8 | b, null, 0);
            CheckRoom(chars, index, n);
            index += _table.Decode(state.Lead << 8 | b, chars, index);
            state.Lead = -1;
        }
        if (flush && state.Lead >= 0)
        {
            Put(chars, index++, '�'); // odd trailing byte
            state.Lead = -1;
        }
        return index - start;
    }

    internal override int Encode(ReadOnlySpan<char> text, byte[]? bytes, int index, ref EncodeState state, bool flush)
    {
        text = WithPending(state.Pending, text);
        state.Pending = null;
        int start = index;
        for (int i = 0; i < text.Length;)
        {
            if (!flush && _table.MayContinue(text, i)) { state.Pending = text.Slice(i).ToString(); break; }
            ushort code = _table.Encode(text, i, out int consumed);
            Put(bytes, index++, (byte)(code >> 8));
            Put(bytes, index++, (byte)code);
            i += consumed;
        }
        return index - start;
    }
}

/// <summary>
/// A mixed single/double-byte EBCDIC CCSID (930, 939, 1399, 935, 937, 933, ...): single-byte
/// characters, and runs of double-byte characters between shift-out (0x0E) and shift-in
/// (0x0F). Encoding follows JTOpen's ConvTableMixedMap: characters below U+0100 (and the
/// euro sign) try the single-byte table first, everything else the double-byte table first.
/// </summary>
internal sealed class MixedEbcdicEncoding : EbcdicTableEncoding
{
    private readonly SingleByteTable _single;
    private readonly DoubleByteTable _double;
    private readonly bool _singleByteOverline;

    /// <param name="ccsid">The mixed CCSID this encoding serves.</param>
    /// <param name="single">The CCSID's single-byte table.</param>
    /// <param name="double">The CCSID's double-byte table.</param>
    /// <param name="singleByteOverline">
    /// U+203E (overline) is single-byte first (JTOpen does this for 935 and 1388).
    /// </param>
    public MixedEbcdicEncoding(int ccsid, SingleByteTable single, DoubleByteTable @double, bool singleByteOverline = false)
        : base(ccsid)
    {
        _single = single;
        _double = @double;
        _singleByteOverline = singleByteOverline;
    }

    internal override DecodeState InitialDecodeState => new() { InDouble = false, Lead = -1 };

    internal override int Decode(ReadOnlySpan<byte> bytes, char[]? chars, int index, ref DecodeState state, bool flush)
    {
        int start = index;
        foreach (byte b in bytes)
        {
            if (!state.InDouble)
            {
                if (b == ShiftOut) state.InDouble = true;
                else Put(chars, index++, _single.ToUnicode[b]);
            }
            else if (state.Lead < 0)
            {
                if (b == ShiftIn) state.InDouble = false;
                else state.Lead = b;
            }
            else
            {
                int code = state.Lead << 8 | b;
                CheckRoom(chars, index, _double.Decode(code, null, 0));
                index += _double.Decode(code, chars, index);
                state.Lead = -1;
            }
        }
        if (flush)
        {
            if (state.Lead >= 0) Put(chars, index++, '�'); // half a double-byte character
            state = InitialDecodeState;
        }
        return index - start;
    }

    internal override int Encode(ReadOnlySpan<char> text, byte[]? bytes, int index, ref EncodeState state, bool flush)
    {
        text = WithPending(state.Pending, text);
        state.Pending = null;
        int start = index;
        for (int i = 0; i < text.Length;)
        {
            if (!flush && _double.MayContinue(text, i)) { state.Pending = text.Slice(i).ToString(); break; }

            char c = text[i];
            int consumed = 1;
            int single = -1, dbl = -1; // what to write: a single-byte or a double-byte code
            if (c < 'Ā' || c == '€' || (c == '‾' && _singleByteOverline))
            {
                byte sb = _single.FromUnicode[c];
                if (sb == SingleByteTable.Substitute && c != '\u001A')
                {
                    ushort db = _double.Encode(text, i, out consumed);
                    if (db == DoubleByteTable.Substitute) single = SingleByteTable.Substitute;
                    else dbl = db;
                }
                else single = sb;
            }
            else
            {
                ushort db = _double.Encode(text, i, out consumed);
                if (db == DoubleByteTable.Substitute && c != '�')
                {
                    byte sb = _single.FromUnicode[c];
                    if (sb != SingleByteTable.Substitute) single = sb;
                    else if (state.InDouble) dbl = DoubleByteTable.Substitute; // substitute in the current mode
                    else single = SingleByteTable.Substitute;
                }
                else dbl = db;
            }

            if (single >= 0)
            {
                if (state.InDouble) { Put(bytes, index++, ShiftIn); state.InDouble = false; }
                Put(bytes, index++, (byte)single);
            }
            else
            {
                if (!state.InDouble) { Put(bytes, index++, ShiftOut); state.InDouble = true; }
                Put(bytes, index++, (byte)(dbl >> 8));
                Put(bytes, index++, (byte)dbl);
            }
            i += consumed;
        }
        if (flush && state.InDouble)
        {
            Put(bytes, index++, ShiftIn);
            state.InDouble = false;
        }
        return index - start;
    }
}
