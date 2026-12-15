using System.Buffers.Binary;
using System.Globalization;
using SharpSeries.Encoding;
using SharpSeries.Types;

namespace SharpSeries.RecordAccess;

/// <summary>
/// One field of a <see cref="RecordFormat"/>: its name, type and size. The byte offset
/// in the record buffer is set when the field is added to a format.
/// </summary>
public sealed class RecordField
{
    /// <summary>Creates a field.</summary>
    /// <param name="name">The system (short) field name.</param>
    /// <param name="type">The buffer type.</param>
    /// <param name="length">Bytes for Char/Binary, characters for Graphic, maximum length for
    /// the varying types, precision for Packed/Zoned; ignored for the fixed-size types.</param>
    /// <param name="scale">Decimal places for Packed/Zoned, fractional digits for Timestamp
    /// (default 0, or 6 for Timestamp).</param>
    /// <param name="ccsid">CCSID of character, graphic and date/time fields (default 37).</param>
    /// <param name="nullable">True when the field allows nulls.</param>
    public RecordField(string name, RecordFieldType type, int length = 0, int scale = -1, int ccsid = 37, bool nullable = false)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        Name = name.Trim().ToUpperInvariant();
        Type = type;
        Length = length;
        Scale = scale >= 0 ? scale : type == RecordFieldType.Timestamp ? 6 : 0;
        Ccsid = ccsid;
        Nullable = nullable;
        ByteLength = type switch
        {
            RecordFieldType.Char or RecordFieldType.Binary or RecordFieldType.Zoned => length,
            RecordFieldType.VarChar or RecordFieldType.VarBinary => 2 + length,
            RecordFieldType.Graphic => 2 * length,
            RecordFieldType.VarGraphic => 2 + 2 * length,
            RecordFieldType.Packed => length / 2 + 1,
            RecordFieldType.SmallInt => 2,
            RecordFieldType.Integer or RecordFieldType.Real => 4,
            RecordFieldType.BigInt or RecordFieldType.Double => 8,
            RecordFieldType.Date => 10,
            RecordFieldType.Time => 8,
            RecordFieldType.Timestamp => Scale == 0 ? 19 : 20 + Scale,
            _ => throw new ArgumentOutOfRangeException(nameof(type)),
        };
        if (ByteLength <= 0) throw new ArgumentOutOfRangeException(nameof(length), $"Field {Name} needs a positive length.");
    }

    /// <summary>The field name, upper case.</summary>
    public string Name { get; }

    /// <summary>The buffer type.</summary>
    public RecordFieldType Type { get; }

    /// <summary>Length or precision, as given to the constructor.</summary>
    public int Length { get; }

    /// <summary>Decimal places or fractional-second digits.</summary>
    public int Scale { get; }

    /// <summary>CCSID of text in the field.</summary>
    public int Ccsid { get; }

    /// <summary>True when the field allows nulls.</summary>
    public bool Nullable { get; }

    /// <summary>The number of bytes the field takes in the record buffer.</summary>
    public int ByteLength { get; }

    /// <summary>The byte offset of the field in the record buffer.</summary>
    public int Offset { get; internal set; }

    /// <summary>
    /// Converts the field's bytes to a .NET value: string (trailing blanks removed for
    /// fixed-length text), decimal, short, int, long, float, double, DateTime (DATE and
    /// TIMESTAMP), TimeSpan (TIME) or byte[].
    /// </summary>
    internal object Decode(ReadOnlySpan<byte> record)
    {
        var b = record.Slice(Offset, ByteLength);
        switch (Type)
        {
            case RecordFieldType.Char: return CcsidConverter.GetString(Ccsid, b).TrimEnd(' ', '\0');
            case RecordFieldType.Graphic: return CcsidConverter.GetString(GraphicCcsid, b).TrimEnd(' ', '\0', '　');
            case RecordFieldType.VarChar:
                return CcsidConverter.GetString(Ccsid, b.Slice(2, Math.Min(BinaryPrimitives.ReadUInt16BigEndian(b), Length)));
            case RecordFieldType.VarGraphic:
                return CcsidConverter.GetString(GraphicCcsid, b.Slice(2, 2 * Math.Min(BinaryPrimitives.ReadUInt16BigEndian(b), Length)));
            case RecordFieldType.Binary: return b.ToArray();
            case RecordFieldType.VarBinary: return b.Slice(2, Math.Min(BinaryPrimitives.ReadUInt16BigEndian(b), Length)).ToArray();
            case RecordFieldType.Packed: return DecimalConverter.ReadPackedDecimal(b, Scale);
            case RecordFieldType.Zoned: return DecimalConverter.ReadZonedDecimal(b, Scale);
            case RecordFieldType.SmallInt: return BinaryPrimitives.ReadInt16BigEndian(b);
            case RecordFieldType.Integer: return BinaryPrimitives.ReadInt32BigEndian(b);
            case RecordFieldType.BigInt: return BinaryPrimitives.ReadInt64BigEndian(b);
            case RecordFieldType.Real: return BinaryPrimitives.ReadSingleBigEndian(b);
            case RecordFieldType.Double: return BinaryPrimitives.ReadDoubleBigEndian(b);
            case RecordFieldType.Date: return DateTimeConverter.ReadDate(b, Ccsid);
            case RecordFieldType.Time: return DateTimeConverter.ReadTime(b, Ccsid);
            case RecordFieldType.Timestamp: return DateTimeConverter.ReadTimestamp(b, Ccsid);
            default: throw new NotSupportedException(Type.ToString());
        }
    }

    /// <summary>Writes a .NET value into the field's bytes. Null writes the field's default.</summary>
    internal void Encode(object? value, Span<byte> record)
    {
        var b = record.Slice(Offset, ByteLength);
        var inv = CultureInfo.InvariantCulture;
        if (value is null or DBNull)
        {
            WriteDefault(record);
            return;
        }
        try
        {
            switch (Type)
            {
                case RecordFieldType.Char: Text(Convert.ToString(value, inv)!, Ccsid, b); break;
                case RecordFieldType.Graphic: Text(Convert.ToString(value, inv)!, GraphicCcsid, b); break;
                case RecordFieldType.VarChar:
                {
                    int n = TextBytes(Convert.ToString(value, inv)!, Ccsid, b[2..], Length);
                    BinaryPrimitives.WriteUInt16BigEndian(b, (ushort)n);
                    break;
                }
                case RecordFieldType.VarGraphic:
                {
                    int n = TextBytes(Convert.ToString(value, inv)!, GraphicCcsid, b[2..], 2 * Length);
                    BinaryPrimitives.WriteUInt16BigEndian(b, (ushort)(n / 2));
                    break;
                }
                case RecordFieldType.Binary:
                {
                    var bytes = (byte[])value;
                    if (bytes.Length > Length) throw TooLong(bytes.Length);
                    b.Clear();
                    bytes.CopyTo(b);
                    break;
                }
                case RecordFieldType.VarBinary:
                {
                    var bytes = (byte[])value;
                    if (bytes.Length > Length) throw TooLong(bytes.Length);
                    b.Clear();
                    BinaryPrimitives.WriteUInt16BigEndian(b, (ushort)bytes.Length);
                    bytes.CopyTo(b[2..]);
                    break;
                }
                case RecordFieldType.Packed: DecimalConverter.WritePacked(Convert.ToDecimal(value, inv), Length, Scale, b); break;
                case RecordFieldType.Zoned: DecimalConverter.WriteZoned(Convert.ToDecimal(value, inv), Length, Scale, b); break;
                case RecordFieldType.SmallInt: BinaryPrimitives.WriteInt16BigEndian(b, Convert.ToInt16(value, inv)); break;
                case RecordFieldType.Integer: BinaryPrimitives.WriteInt32BigEndian(b, Convert.ToInt32(value, inv)); break;
                case RecordFieldType.BigInt: BinaryPrimitives.WriteInt64BigEndian(b, Convert.ToInt64(value, inv)); break;
                case RecordFieldType.Real: BinaryPrimitives.WriteSingleBigEndian(b, Convert.ToSingle(value, inv)); break;
                case RecordFieldType.Double: BinaryPrimitives.WriteDoubleBigEndian(b, Convert.ToDouble(value, inv)); break;
                case RecordFieldType.Date:
                {
                    var d = value switch { DateOnly o => o.ToDateTime(TimeOnly.MinValue), string s => DateTime.Parse(s, inv), _ => Convert.ToDateTime(value, inv) };
                    Text(d.ToString("yyyy-MM-dd", inv), Ccsid, b);
                    break;
                }
                case RecordFieldType.Time:
                {
                    var t = value switch
                    {
                        TimeSpan ts => ts,
                        TimeOnly o => o.ToTimeSpan(),
                        DateTime dt => dt.TimeOfDay,
                        string s => TimeSpan.Parse(s.Replace('.', ':'), inv),
                        _ => throw new InvalidCastException(),
                    };
                    Text($"{(int)t.TotalHours:00}.{t.Minutes:00}.{t.Seconds:00}", Ccsid, b);
                    break;
                }
                case RecordFieldType.Timestamp:
                {
                    var dt = value is string s ? DateTime.Parse(s, inv) : Convert.ToDateTime(value, inv);
                    string text = dt.ToString("yyyy-MM-dd-HH.mm.ss", inv);
                    if (Scale > 0) text += "." + dt.ToString("fffffff", inv).PadRight(Scale, '0')[..Scale];
                    Text(text, Ccsid, b);
                    break;
                }
            }
        }
        catch (Exception ex) when (ex is InvalidCastException or FormatException or OverflowException)
        {
            throw new ArgumentException($"Value '{value}' ({value.GetType().Name}) cannot be stored in field {Name} ({Type}).", ex);
        }
    }

    /// <summary>Blanks for text, zero for numbers, the epoch for dates.</summary>
    internal void WriteDefault(Span<byte> record)
    {
        var field = record.Slice(Offset, ByteLength);
        switch (Type)
        {
            case RecordFieldType.Char: Text("", Ccsid, field); break;
            case RecordFieldType.Graphic: Text("", GraphicCcsid, field); break;
            case RecordFieldType.Packed: DecimalConverter.WritePacked(0m, Length, Scale, field); break;
            case RecordFieldType.Zoned: DecimalConverter.WriteZoned(0m, Length, Scale, field); break;
            case RecordFieldType.Date: Text("0001-01-01", Ccsid, field); break;
            case RecordFieldType.Time: Text("00.00.00", Ccsid, field); break;
            case RecordFieldType.Timestamp:
                Text(Scale == 0 ? "0001-01-01-00.00.00" : "0001-01-01-00.00.00." + new string('0', Scale), Ccsid, field);
                break;
            default: field.Clear(); break;
        }
    }

    private int GraphicCcsid => Ccsid is 1200 or 13488 ? Ccsid : 1200;

    private ArgumentException TooLong(int length)
        => new($"A value of {length} bytes does not fit field {Name} ({ByteLength} bytes).");

    /// <summary>Writes text and pads with blanks to the field's width.</summary>
    private void Text(string value, int ccsid, Span<byte> field)
    {
        int n = TextBytes(value, ccsid, field, field.Length);
        var blank = CcsidConverter.GetBytes(ccsid, " ");
        for (int i = n; i < field.Length; i++) field[i] = blank[(i - n) % blank.Length];
    }

    private int TextBytes(string value, int ccsid, Span<byte> destination, int maxBytes)
    {
        var bytes = CcsidConverter.GetBytes(ccsid, value);
        if (bytes.Length > maxBytes)
        {
            // Allow trailing blanks to be cut, like the database does for CHAR.
            var blank = CcsidConverter.GetBytes(ccsid, " ");
            int keep = maxBytes - maxBytes % blank.Length;
            for (int i = keep; i < bytes.Length; i++)
                if (bytes[i] != blank[(i - keep) % blank.Length]) throw TooLong(bytes.Length);
            bytes = bytes.AsSpan(0, keep).ToArray();
        }
        bytes.CopyTo(destination);
        return bytes.Length;
    }

    /// <inheritdoc/>
    public override string ToString() => $"{Name} {Type}({Length}{(Scale != 0 ? "," + Scale : "")})";
}
