// This file is a derivative work of JTOpen (AS400JDBCPreparedStatementImpl.java,
// DBExtendedDataFormat.java, DBExtendedData.java).
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 1997-2010 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.
// This file has been modified from the original.

using System.Buffers.Binary;
using System.Data;
using System.Data.Common;
using System.Globalization;
using SharpSeries.Encoding;
using SharpSeries.Types;

namespace SharpSeries.HostServer;

/// <summary>
/// The parameter marker values of one execution, ready to send: the format describing
/// each value (Change Descriptor, 0x1E00, parameter 0x381E) and one row of data
/// (parameter 0x381F), both in JTOpen's extended layouts.
/// </summary>
internal sealed class ParameterSet
{
    public required List<ColumnDef> Formats { get; init; }
    public required byte[] Format { get; init; }
    public required byte[] Data { get; init; }

    /// <summary>How many rows of values <see cref="Data"/> holds (more than one for a blocked insert).</summary>
    public int RowCount { get; init; } = 1;
}

/// <summary>
/// Turns <see cref="DbParameter"/> values into parameter marker data that the server binds
/// to the statement's markers, so values never become part of the SQL text.
/// </summary>
/// <remarks>
/// An input value is described by its own .NET type (a string as UTF-16 VARGRAPHIC, an
/// int as INTEGER, a decimal as packed DECIMAL, ...) and the server converts it to the
/// marker's type with its usual assignment rules, as for a host variable. Output and
/// input/output parameters use the type the server described for the marker, so the
/// value comes back in that type.
/// </remarks>
internal static class ParameterEncoder
{
    /// <summary>Longest string sent as VARGRAPHIC; longer ones go as DBCLOB.</summary>
    internal const int MaxVarGraphicChars = 16370;

    /// <summary>Longest byte array sent as VARBINARY; longer ones go as BLOB.</summary>
    internal const int MaxVarBinaryBytes = 32739;

    private const int Utf16 = 1200;
    private const int FormatHeader = 16, FormatField = 64, DataHeader = 20;

    private readonly record struct Encoded(ColumnDef Format, byte[] Bytes, bool IsNull);

    /// <summary>
    /// Encodes <paramref name="parameters"/> (one per marker, in order).
    /// <paramref name="server"/> is the parameter marker format from the prepare, used
    /// for output parameters; null if the server sent none.
    /// </summary>
    public static ParameterSet Encode(IReadOnlyList<DbParameter> parameters, IReadOnlyList<ColumnDef>? server)
    {
        var encoded = new List<Encoded>(parameters.Count);
        for (int i = 0; i < parameters.Count; i++)
        {
            var p = parameters[i];
            var marker = server != null && i < server.Count ? server[i] : null;
            try
            {
                encoded.Add(p.Direction switch
                {
                    ParameterDirection.Input => EncodeInput(p),
                    ParameterDirection.Output => EncodeOutput(p, marker),
                    ParameterDirection.InputOutput => EncodeAsMarker(p, marker),
                    _ => throw new NotSupportedException($"Parameter direction {p.Direction} cannot be bound to a marker."),
                });
            }
            catch (Exception ex) when (ex is OverflowException or FormatException or InvalidCastException)
            {
                throw new ArgumentException($"Parameter {Describe(p, i)} cannot be sent: {ex.Message}", p.ParameterName, ex);
            }
        }

        return Build([encoded]);
    }

    /// <summary>
    /// Encodes several rows of input values for one execution of a statement over all of
    /// them (a blocked insert): JTOpen sends every row in one 0x381F block, described by a
    /// single format. Each column takes one format for all rows: varying-length text and
    /// binary values are padded to the longest, decimals take the largest scale, and a
    /// column whose values differ in type is encoded as the server described its marker.
    /// Returns null when the rows cannot share a format (a LOB value, an output parameter,
    /// or types the marker format cannot carry); the caller then runs them one at a time.
    /// </summary>
    public static ParameterSet? EncodeRows(IReadOnlyList<IReadOnlyList<DbParameter>> rows, IReadOnlyList<ColumnDef>? server)
    {
        if (rows.Count == 0) return null;
        int columns = rows[0].Count;
        var encoded = new List<Encoded[]>(rows.Count);
        for (int r = 0; r < rows.Count; r++)
        {
            var row = rows[r];
            if (row.Count != columns) return null;
            var values = new Encoded[columns];
            for (int c = 0; c < columns; c++)
            {
                var p = row[c];
                if (p.Direction != ParameterDirection.Input) return null;
                try { values[c] = EncodeInput(p); }
                catch (Exception ex) when (ex is OverflowException or FormatException or InvalidCastException)
                {
                    throw new ArgumentException($"Parameter {Describe(p, c)} of row {r + 1} cannot be sent: {ex.Message}", p.ParameterName, ex);
                }
            }
            encoded.Add(values);
        }

        for (int c = 0; c < columns; c++)
        {
            if (!UnifyColumn(encoded, rows, c, server != null && c < server.Count ? server[c] : null))
                return null;
        }
        return Build(encoded.Select(e => (IReadOnlyList<Encoded>)e).ToList());
    }

    // Gives column c one format in every row, rewriting the rows' values to fit it.
    private static bool UnifyColumn(List<Encoded[]> rows, IReadOnlyList<IReadOnlyList<DbParameter>> parameters, int c, ColumnDef? marker)
    {
        var values = rows.Select(r => r[c]).Where(e => !e.IsNull).ToList();
        ColumnDef format;
        if (values.Count == 0)
        {
            format = rows[0][c].Format;
        }
        else if (values.Any(v => v.Format.Type is 404 or 412))
        {
            return false; // LOB values: the server keeps room for one row's locators only
        }
        else if (values.All(v => v.Format.Type == values[0].Format.Type && v.Format.Ccsid == values[0].Format.Ccsid))
        {
            var first = values[0].Format;
            switch (first.Type)
            {
                case 464: case 908:
                    format = new ColumnDef { Type = first.Type, Ccsid = first.Ccsid, Length = values.Max(v => v.Format.Length) };
                    for (int r = 0; r < rows.Count; r++)
                        if (!rows[r][c].IsNull) rows[r][c] = rows[r][c] with { Format = format, Bytes = Pad(rows[r][c].Bytes, format.Length) };
                    break;
                case 484:
                {
                    int scale = values.Max(v => v.Format.Scale);
                    format = new ColumnDef { Type = 484, Precision = 31, Scale = scale, Length = 16 };
                    for (int r = 0; r < rows.Count; r++)
                    {
                        if (rows[r][c].IsNull || rows[r][c].Format.Scale == scale) continue;
                        try { rows[r][c] = Packed(ToDb2Decimal(parameters[r][c].Value!), 31, scale); }
                        catch (OverflowException) { return UseMarker(rows, parameters, c, marker); }
                    }
                    break;
                }
                default:
                    if (values.Any(v => v.Format.Length != first.Length || v.Format.Scale != first.Scale || v.Format.Precision != first.Precision))
                        return UseMarker(rows, parameters, c, marker);
                    format = first;
                    break;
            }
        }
        else
        {
            return UseMarker(rows, parameters, c, marker);
        }

        for (int r = 0; r < rows.Count; r++)
            if (rows[r][c].IsNull) rows[r][c] = new Encoded(format, new byte[format.Length], true);
        return true;
    }

    // Encodes every value of column c as the server described the marker.
    private static bool UseMarker(List<Encoded[]> rows, IReadOnlyList<IReadOnlyList<DbParameter>> parameters, int c, ColumnDef? marker)
    {
        if (marker == null) return false;
        try
        {
            for (int r = 0; r < rows.Count; r++)
                rows[r][c] = EncodeAsMarker(parameters[r][c], marker);
            return true;
        }
        catch (Exception ex) when (ex is NotSupportedException or OverflowException or FormatException or InvalidCastException)
        {
            return false;
        }
    }

    private static byte[] Pad(byte[] bytes, int length)
    {
        if (bytes.Length == length) return bytes;
        byte[] padded = new byte[length];
        bytes.CopyTo(padded, 0);
        return padded;
    }

    // The format (0x381E) and data (0x381F) of rows that share one format: all indicators
    // (row by row) first, then the rows' values, as JTOpen's DBExtendedData lays them out.
    private static ParameterSet Build(IReadOnlyList<IReadOnlyList<Encoded>> rows)
    {
        var encoded = rows[0];
        int rowSize = encoded.Sum(e => e.Format.Length);
        byte[] format = new byte[FormatHeader + encoded.Count * FormatField];
        BinaryPrimitives.WriteInt32BigEndian(format.AsSpan(0, 4), 1);                 // consistency token
        BinaryPrimitives.WriteInt32BigEndian(format.AsSpan(4, 4), encoded.Count);
        BinaryPrimitives.WriteInt32BigEndian(format.AsSpan(12, 4), rowSize);
        for (int i = 0; i < encoded.Count; i++)
        {
            var f = format.AsSpan(FormatHeader + i * FormatField, FormatField);
            var col = encoded[i].Format;
            BinaryPrimitives.WriteInt16BigEndian(f.Slice(0, 2), FormatField);
            BinaryPrimitives.WriteUInt16BigEndian(f.Slice(2, 2), (ushort)(col.Type | 1));
            BinaryPrimitives.WriteInt32BigEndian(f.Slice(4, 4), col.Length);
            BinaryPrimitives.WriteInt16BigEndian(f.Slice(8, 2), (short)col.Scale);
            BinaryPrimitives.WriteInt16BigEndian(f.Slice(10, 2), (short)col.Precision);
            BinaryPrimitives.WriteUInt16BigEndian(f.Slice(12, 2), (ushort)col.Ccsid);
            // Name length, name CCSID and name stay zero, as JTOpen sends them.
        }

        byte[] data = new byte[DataHeader + rows.Count * (encoded.Count * 2 + rowSize)];
        BinaryPrimitives.WriteInt32BigEndian(data.AsSpan(0, 4), 1);                   // consistency token
        BinaryPrimitives.WriteInt32BigEndian(data.AsSpan(4, 4), rows.Count);          // row count
        BinaryPrimitives.WriteInt16BigEndian(data.AsSpan(8, 2), (short)encoded.Count);
        BinaryPrimitives.WriteInt16BigEndian(data.AsSpan(10, 2), 2);                  // indicator size
        BinaryPrimitives.WriteInt32BigEndian(data.AsSpan(16, 4), rowSize);
        int indicator = DataHeader, value = DataHeader + rows.Count * encoded.Count * 2;
        foreach (var row in rows)
        {
            foreach (var e in row)
            {
                BinaryPrimitives.WriteInt16BigEndian(data.AsSpan(indicator, 2), (short)(e.IsNull ? -1 : 0));
                e.Bytes.CopyTo(data.AsSpan(value, e.Format.Length));
                indicator += 2;
                value += e.Format.Length;
            }
        }

        return new ParameterSet { Formats = encoded.Select(e => e.Format).ToList(), Format = format, Data = data, RowCount = rows.Count };
    }

    private static string Describe(DbParameter p, int index)
        => string.IsNullOrEmpty(p.ParameterName) ? $"{index + 1}" : $"{index + 1} ('{p.ParameterName}')";

    private static bool IsNull(object? value) => value is null || value is DBNull;

    // ---- Input values: described by their own type ----

    private static Encoded EncodeInput(DbParameter p)
    {
        object? value = p.Value;
        if (IsNull(value))
            return NullOf(p.DbType);

        var inv = CultureInfo.InvariantCulture;
        switch (value)
        {
            case string s: return Text(s);
            case char c: return Text(c.ToString());
            case char[] chars: return Text(new string(chars));
            case Guid g: return Text(g.ToString());
            case bool b: return Small((short)(b ? 1 : 0));
            case byte by: return Small(by);
            case sbyte sb: return Small(sb);
            case short sh: return Small(sh);
            case ushort us: return Int(us);
            case int i: return Int(i);
            case uint ui: return Big(ui);
            case long l: return Big(l);
            case ulong ul: return Packed(new Db2Decimal(ul, 0), 20, 0);
            case decimal d: return Decimal(d);
            case Db2Decimal dd: return dd.IsFinite ? Text(dd.ToString()) : throw new OverflowException($"{dd} cannot be sent as a parameter value.");
            case System.Numerics.BigInteger bi: return Text(bi.ToString(inv));
            case double dbl:
                if (!double.IsFinite(dbl)) throw new OverflowException($"{dbl} cannot be sent to Db2.");
                return Float(dbl);
            case float f:
                if (!float.IsFinite(f)) throw new OverflowException($"{f} cannot be sent to Db2.");
                return Real(f);
            case DateTime dt:
                return p.DbType switch
                {
                    DbType.Date => Text(dt.ToString("yyyy-MM-dd", inv)),
                    DbType.Time => Text(dt.ToString("HH.mm.ss", inv)),
                    _ => Text(dt.ToString("yyyy-MM-dd-HH.mm.ss.ffffff", inv)),
                };
            case DateTimeOffset dto: return Text(dto.UtcDateTime.ToString("yyyy-MM-dd-HH.mm.ss.ffffff", inv));
            case DateOnly date: return Text(date.ToString("yyyy-MM-dd", inv));
            case TimeOnly time: return Text(time.ToString("HH.mm.ss", inv));
            case TimeSpan span when span >= TimeSpan.Zero && span < TimeSpan.FromDays(1):
                return Text(new TimeOnly(span.Ticks).ToString("HH.mm.ss", inv));
            case byte[] bytes: return Binary(bytes);
            case ReadOnlyMemory<byte> rom: return Binary(rom.ToArray());
            case Memory<byte> mem: return Binary(mem.ToArray());
        }

        // Anything else: its invariant-culture text, which the server converts.
        return Text(Convert.ToString(value, inv) ?? "");
    }

    private static Encoded NullOf(DbType type) => type switch
    {
        DbType.Binary => new Encoded(new ColumnDef { Type = 908, Length = 3 }, new byte[3], true),
        DbType.Int16 or DbType.Byte or DbType.SByte or DbType.Boolean => new Encoded(new ColumnDef { Type = 500, Length = 2 }, new byte[2], true),
        DbType.Int32 or DbType.UInt16 => new Encoded(new ColumnDef { Type = 496, Length = 4 }, new byte[4], true),
        DbType.Int64 or DbType.UInt32 => new Encoded(new ColumnDef { Type = 492, Length = 8 }, new byte[8], true),
        DbType.Double or DbType.Single => new Encoded(new ColumnDef { Type = 480, Length = 8 }, new byte[8], true),
        DbType.Decimal or DbType.Currency or DbType.VarNumeric or DbType.UInt64
            => new Encoded(new ColumnDef { Type = 484, Length = 16, Precision = 31 }, new byte[16], true),
        _ => new Encoded(new ColumnDef { Type = 464, Length = 4, Ccsid = Utf16 }, new byte[4], true),
    };

    private static Encoded Text(string s)
    {
        byte[] utf16 = System.Text.Encoding.BigEndianUnicode.GetBytes(s);
        int units = utf16.Length / 2;
        if (units <= MaxVarGraphicChars)
        {
            // VARGRAPHIC: a 2-byte count of characters, then the characters. At least one
            // character of room, since a zero-length field is not allowed.
            int capacity = Math.Max(units, 1);
            byte[] bytes = new byte[2 + capacity * 2];
            BinaryPrimitives.WriteUInt16BigEndian(bytes, (ushort)units);
            utf16.CopyTo(bytes, 2);
            return new Encoded(new ColumnDef { Type = 464, Length = bytes.Length, Ccsid = Utf16 }, bytes, false);
        }

        // DBCLOB: a 4-byte count of characters, then the characters.
        byte[] lob = new byte[4 + utf16.Length];
        BinaryPrimitives.WriteInt32BigEndian(lob, units);
        utf16.CopyTo(lob, 4);
        return new Encoded(new ColumnDef { Type = 412, Length = lob.Length, Ccsid = Utf16 }, lob, false);
    }

    private static Encoded Binary(byte[] value)
    {
        if (value.Length <= MaxVarBinaryBytes)
        {
            byte[] bytes = new byte[2 + Math.Max(value.Length, 1)];
            BinaryPrimitives.WriteUInt16BigEndian(bytes, (ushort)value.Length);
            value.CopyTo(bytes, 2);
            return new Encoded(new ColumnDef { Type = 908, Length = bytes.Length, Ccsid = ColumnDecoder.BinaryCcsid }, bytes, false);
        }

        byte[] lob = new byte[4 + value.Length];
        BinaryPrimitives.WriteInt32BigEndian(lob, value.Length);
        value.CopyTo(lob, 4);
        return new Encoded(new ColumnDef { Type = 404, Length = lob.Length, Ccsid = ColumnDecoder.BinaryCcsid }, lob, false);
    }

    private static Encoded Small(short v)
    {
        byte[] b = new byte[2];
        BinaryPrimitives.WriteInt16BigEndian(b, v);
        return new Encoded(new ColumnDef { Type = 500, Length = 2 }, b, false);
    }

    private static Encoded Int(int v)
    {
        byte[] b = new byte[4];
        BinaryPrimitives.WriteInt32BigEndian(b, v);
        return new Encoded(new ColumnDef { Type = 496, Length = 4 }, b, false);
    }

    private static Encoded Big(long v)
    {
        byte[] b = new byte[8];
        BinaryPrimitives.WriteInt64BigEndian(b, v);
        return new Encoded(new ColumnDef { Type = 492, Length = 8 }, b, false);
    }

    private static Encoded Float(double v)
    {
        byte[] b = new byte[8];
        BinaryPrimitives.WriteDoubleBigEndian(b, v);
        return new Encoded(new ColumnDef { Type = 480, Length = 8 }, b, false);
    }

    private static Encoded Real(float v)
    {
        byte[] b = new byte[4];
        BinaryPrimitives.WriteSingleBigEndian(b, v);
        return new Encoded(new ColumnDef { Type = 480, Length = 4 }, b, false);
    }

    private static Encoded Decimal(decimal d)
    {
        Db2Decimal exact = d;
        // decimal has at most 29 digits; 31 always leaves room for its integer part.
        return Packed(exact, 31, Math.Max(exact.Scale, 0));
    }

    private static Encoded Packed(Db2Decimal value, int precision, int scale)
    {
        byte[] b = new byte[precision / 2 + 1];
        DecimalConverter.WritePacked(value, precision, scale, b);
        return new Encoded(new ColumnDef { Type = 484, Length = b.Length, Precision = precision, Scale = scale }, b, false);
    }

    // ---- Output and input/output values: described as the server described the marker ----

    private static Encoded EncodeOutput(DbParameter p, ColumnDef? marker)
    {
        var format = MarkerFormat(p, marker);
        return new Encoded(format, new byte[format.Length], true);
    }

    private static ColumnDef MarkerFormat(DbParameter p, ColumnDef? marker)
    {
        if (marker == null)
            throw new InvalidOperationException($"The server did not describe parameter '{p.ParameterName}', so it cannot be an output parameter.");
        return new ColumnDef
        {
            Name = marker.Name,
            Type = marker.Type & ~1,
            Length = marker.Length,
            Scale = marker.Scale,
            Precision = marker.Precision,
            Ccsid = marker.Ccsid,
            LobMaxSize = marker.LobMaxSize,
        };
    }

    private static Encoded EncodeAsMarker(DbParameter p, ColumnDef? marker)
    {
        var col = MarkerFormat(p, marker);
        if (IsNull(p.Value))
            return new Encoded(col, new byte[col.Length], true);

        byte[] b = new byte[col.Length];
        object v = p.Value!;
        var inv = CultureInfo.InvariantCulture;
        switch (col.Type)
        {
            case 500: BinaryPrimitives.WriteInt16BigEndian(b, Convert.ToInt16(v, inv)); break;
            case 496: BinaryPrimitives.WriteInt32BigEndian(b, Convert.ToInt32(v, inv)); break;
            case 492: BinaryPrimitives.WriteInt64BigEndian(b, Convert.ToInt64(v, inv)); break;
            case 480:
                if (col.Length == 4) BinaryPrimitives.WriteSingleBigEndian(b, Convert.ToSingle(v, inv));
                else BinaryPrimitives.WriteDoubleBigEndian(b, Convert.ToDouble(v, inv));
                break;
            case 484: DecimalConverter.WritePacked(ToDb2Decimal(v), col.Precision, col.Scale, b); break;
            case 488: DecimalConverter.WriteZoned(ToDb2Decimal(v), col.Precision, col.Scale, b); break;
            case 2436: b[0] = Convert.ToBoolean(v, inv) ? (byte)0xF1 : (byte)0xF0; break;
            case 452: case 468: case 384: case 388: case 392:
                FixedText(col, TextOf(v, col.Type), b); break;
            case 448: case 464:
                VaryingText(col, TextOf(v, col.Type), b); break;
            case 912:
                Fit(v as byte[] ?? throw new InvalidCastException("A BINARY parameter needs a byte[] value."), b, col.Length, "BINARY");
                break;
            case 908:
            {
                byte[] bytes = v as byte[] ?? throw new InvalidCastException("A VARBINARY parameter needs a byte[] value.");
                if (bytes.Length > col.Length - 2) throw new OverflowException($"{bytes.Length} bytes do not fit VARBINARY({col.Length - 2}).");
                BinaryPrimitives.WriteUInt16BigEndian(b, (ushort)bytes.Length);
                bytes.CopyTo(b, 2);
                break;
            }
            default:
                throw new NotSupportedException(
                    $"Input/output parameters of type {ColumnDecoder.TypeName(col)} are not supported; pass the value as a separate input parameter.");
        }
        return new Encoded(col, b, false);
    }

    private static Db2Decimal ToDb2Decimal(object v) => v switch
    {
        Db2Decimal d => d,
        decimal d => d,
        _ => Convert.ToDecimal(v, CultureInfo.InvariantCulture),
    };

    private static string TextOf(object v, int type)
    {
        var inv = CultureInfo.InvariantCulture;
        return (type, v) switch
        {
            (384, DateTime dt) => dt.ToString("yyyy-MM-dd", inv),
            (384, DateOnly d) => d.ToString("yyyy-MM-dd", inv),
            (388, DateTime dt) => dt.ToString("HH.mm.ss", inv),
            (388, TimeOnly t) => t.ToString("HH.mm.ss", inv),
            (388, TimeSpan ts) => new TimeOnly(ts.Ticks).ToString("HH.mm.ss", inv),
            (392, DateTime dt) => dt.ToString("yyyy-MM-dd-HH.mm.ss.ffffff", inv),
            (_, DateTime dt) => dt.ToString("yyyy-MM-dd-HH.mm.ss.ffffff", inv),
            _ => Convert.ToString(v, inv) ?? "",
        };
    }

    // Graphic types count double-byte characters; the rest count bytes.
    private static bool IsGraphic(int type) => type is 468 or 464;

    private static int TextCcsid(ColumnDef col) => col.Ccsid is 0 or 65535 ? 37 : col.Ccsid;

    private static void FixedText(ColumnDef col, string text, byte[] destination)
    {
        int ccsid = TextCcsid(col);
        byte[] bytes = EncodeToFit(ccsid, text, col.Length);
        Fit(bytes, destination, col.Length, ColumnDecoder.TypeName(col));
        byte[] blank = CcsidConverter.GetBytes(ccsid, IsGraphic(col.Type) ? "　" : " ");
        if (IsGraphic(col.Type) && ccsid is 1200 or 13488) blank = [0x00, 0x20];
        for (int i = bytes.Length; i + blank.Length <= destination.Length; i += blank.Length)
            blank.CopyTo(destination, i);
    }

    private static void VaryingText(ColumnDef col, string text, byte[] destination)
    {
        byte[] bytes = EncodeToFit(TextCcsid(col), text, col.Length - 2);
        if (bytes.Length > col.Length - 2)
            throw new OverflowException($"The value does not fit {ColumnDecoder.TypeName(col)}({ColumnDecoder.ColumnSize(col)}).");
        BinaryPrimitives.WriteUInt16BigEndian(destination, (ushort)(IsGraphic(col.Type) ? bytes.Length / 2 : bytes.Length));
        bytes.CopyTo(destination, 2);
    }

    // Encodes text for a column of maxBytes bytes. A value that is too long only because
    // of trailing blanks loses them (as SQL assignment does); anything else is returned
    // whole for the caller to reject. Mixed and double-byte CCSIDs are cut between
    // characters, never inside a double-byte character or before the closing shift-in.
    private static byte[] EncodeToFit(int ccsid, string text, int maxBytes)
    {
        byte[] bytes = CcsidConverter.GetBytes(ccsid, text);
        if (bytes.Length <= maxBytes || maxBytes < 0) return bytes;
        byte[] cut = CcsidConverter.GetBytes(ccsid, text, maxBytes, out int charsEncoded);
        return text.Substring(charsEncoded).TrimEnd(' ', '\u3000').Length == 0 ? cut : bytes;
    }

    private static void Fit(byte[] bytes, byte[] destination, int length, string type)
    {
        if (bytes.Length > length) throw new OverflowException($"The value does not fit {type}({length}).");
        bytes.CopyTo(destination, 0);
    }
}
