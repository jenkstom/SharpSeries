using System.Buffers.Binary;
using SharpSeries.Encoding;
using SharpSeries.HostServer;

namespace SharpSeries.Types;

/// <summary>
/// Turns the bytes of one result-set cell into a .NET value according to the column's
/// SQL type code (as JTOpen SQLDataFactory maps them). Types it cannot decode faithfully
/// (DATALINK, user-defined types) throw <see cref="NotSupportedException"/> naming a CAST
/// that works; malformed data throws. Nothing is ever silently replaced or guessed.
/// </summary>
internal static class ColumnDecoder
{
    /// <summary>CCSID marking character columns that hold binary data (FOR BIT DATA).</summary>
    public const int BinaryCcsid = 65535;

    /// <summary>Decodes one cell. The type code's low (nullable) bit is ignored.</summary>
    public static object Decode(ColumnDef col, ReadOnlySpan<byte> cell) => Decode(col, cell, readLocator: null);

    /// <summary>
    /// Decodes one cell. LOB values larger than the connection's LOB threshold arrive as a
    /// 4-byte locator; <paramref name="readLocator"/> reads the bytes behind one (null: such a
    /// column throws). DECIMAL, NUMERIC and DECFLOAT values that do not fit
    /// <see cref="decimal"/> throw <see cref="OverflowException"/>; read those with
    /// <see cref="DecodeExactDecimal"/>.
    /// </summary>
    public static object Decode(ColumnDef col, ReadOnlySpan<byte> cell, Func<int, byte[]>? readLocator)
    {
        switch (col.Type & ~1)
        {
            case 404: // BLOB, inline: 4-byte length, then the bytes
                return LobData(cell, bytesPerUnit: 1).ToArray();
            case 408: // CLOB, inline
                return col.Ccsid == BinaryCcsid ? LobData(cell, 1).ToArray() : CcsidConverter.GetString(col.Ccsid, LobData(cell, 1));
            case 412: // DBCLOB, inline: the length counts double-byte characters
                return CcsidConverter.GetString(col.Ccsid, LobData(cell, 2));
            case 988: // XML, inline
                return CcsidConverter.GetString(XmlCcsid(col), LobData(cell, 1));

            case 960: case 964: case 968: case 2452: // LOB and XML locators
            {
                if (readLocator == null)
                    throw new NotSupportedException($"Column '{col.Name}' is a {TypeName(col)} sent as a locator, which can only be read while its reader is open.");
                byte[] data = readLocator(BinaryPrimitives.ReadInt32BigEndian(Exactly(cell, 4)));
                return (col.Type & ~1) switch
                {
                    960 => data,
                    2452 => CcsidConverter.GetString(XmlCcsid(col), data),
                    _ when col.Ccsid == BinaryCcsid => data,
                    _ => CcsidConverter.GetString(col.Ccsid, data),
                };
            }

            case 452: // CHAR (FOR BIT DATA when CCSID 65535)
                return col.Ccsid == BinaryCcsid ? cell.ToArray() : CcsidConverter.GetString(col.Ccsid, cell).TrimEnd(' ');

            case 448: // VARCHAR
            case 456: // LONG VARCHAR
                {
                    var data = VaryingData(cell, bytesPerUnit: 1);
                    return col.Ccsid == BinaryCcsid ? data.ToArray() : CcsidConverter.GetString(col.Ccsid, data);
                }

            case 468: // GRAPHIC: fixed, padded with blanks
                return CcsidConverter.GetString(col.Ccsid, cell).TrimEnd(' ', '　');

            case 464: // VARGRAPHIC: length prefix counts double-byte characters
            case 472: // LONG VARGRAPHIC
                return CcsidConverter.GetString(col.Ccsid, VaryingData(cell, bytesPerUnit: 2));

            case 912: // BINARY
                return cell.ToArray();

            case 908: // VARBINARY
            case 904: // ROWID
                return VaryingData(cell, bytesPerUnit: 1).ToArray();

            case 500: // SMALLINT
                return BinaryPrimitives.ReadInt16BigEndian(Exactly(cell, 2));
            case 496: // INTEGER
                return BinaryPrimitives.ReadInt32BigEndian(Exactly(cell, 4));
            case 492: // BIGINT
                return BinaryPrimitives.ReadInt64BigEndian(Exactly(cell, 8));

            case 480: // FLOAT: REAL (4 bytes) or DOUBLE (8 bytes)
                return col.Length == 4
                    ? (object)BinaryPrimitives.ReadSingleBigEndian(Exactly(cell, 4))
                    : BinaryPrimitives.ReadDoubleBigEndian(Exactly(cell, 8));

            case 484: // DECIMAL (packed)
                return DecimalConverter.ReadPackedDecimal(cell, col.Scale);
            case 488: // NUMERIC (zoned)
                return DecimalConverter.ReadZonedDecimal(cell, col.Scale);

            case 996: // DECFLOAT: decimal64 for precision 16, decimal128 for 34
                return DecFloatConverter.Read(cell[..(col.Precision == 16 ? 8 : 16)]);

            case 2436: // BOOLEAN: EBCDIC '0' is false
                return Exactly(cell, 1)[0] != 0xF0;

            case 384: // DATE
                return DateTimeConverter.ReadDate(cell, col.Ccsid);
            case 388: // TIME
                return DateTimeConverter.ReadTime(cell, col.Ccsid);
            case 392: // TIMESTAMP
                return DateTimeConverter.ReadTimestamp(cell, col.Ccsid);

            default:
                throw new NotSupportedException(
                    $"Column '{col.Name}' has SQL type {col.Type}, which this provider cannot read. CAST it to a supported type in the query.");
        }
    }

    /// <summary>
    /// Decodes a DECIMAL, NUMERIC or DECFLOAT cell exactly, whatever its size: up to 63
    /// digits, and DECFLOAT's NaN and infinities.
    /// </summary>
    public static Db2Decimal DecodeExactDecimal(ColumnDef col, ReadOnlySpan<byte> cell) => (col.Type & ~1) switch
    {
        484 => DecimalConverter.ReadPackedExact(cell, col.Scale),
        488 => DecimalConverter.ReadZonedExact(cell, col.Scale),
        996 => DecFloatConverter.ReadExact(cell[..(col.Precision == 16 ? 8 : 16)]),
        _ => throw new InvalidCastException($"Column '{col.Name}' is a {TypeName(col)}, not a decimal type."),
    };

    /// <summary>True for DECIMAL, NUMERIC and DECFLOAT columns.</summary>
    public static bool IsDecimal(ColumnDef col) => (col.Type & ~1) is 484 or 488 or 996;

    /// <summary>True for LOB and XML columns, inline or as locators.</summary>
    public static bool IsLob(ColumnDef col) => (col.Type & ~1) is 404 or 408 or 412 or 988 or 960 or 964 or 968 or 2452;

    // XML arrives in the column's CCSID; one of 65535 means the server sent it as UTF-8.
    private static int XmlCcsid(ColumnDef col) => col.Ccsid is 0 or BinaryCcsid ? 1208 : col.Ccsid;

    // An inline LOB value: a 4-byte count of units, then the data.
    private static ReadOnlySpan<byte> LobData(ReadOnlySpan<byte> cell, int bytesPerUnit)
    {
        if (cell.Length < 4) throw new InvalidDataException("LOB field is shorter than its length prefix.");
        long length = (long)BinaryPrimitives.ReadUInt32BigEndian(cell) * bytesPerUnit;
        if (length > cell.Length - 4)
            throw new InvalidDataException($"LOB field declares {length} bytes but holds {cell.Length - 4}.");
        return cell.Slice(4, (int)length);
    }

    /// <summary>The .NET type <see cref="Decode(ColumnDef, ReadOnlySpan{byte})"/> returns for a column.</summary>
    public static Type FieldType(ColumnDef col) => (col.Type & ~1) switch
    {
        404 or 960 => typeof(byte[]),
        408 or 964 when col.Ccsid == BinaryCcsid => typeof(byte[]),
        408 or 412 or 988 or 964 or 968 or 2452 => typeof(string),
        452 or 448 or 456 when col.Ccsid == BinaryCcsid => typeof(byte[]),
        452 or 448 or 456 or 468 or 464 or 472 => typeof(string),
        912 or 908 or 904 => typeof(byte[]),
        500 => typeof(short),
        496 => typeof(int),
        492 => typeof(long),
        480 => col.Length == 4 ? typeof(float) : typeof(double),
        484 or 488 or 996 => typeof(decimal),
        2436 => typeof(bool),
        384 or 392 => typeof(DateTime),
        388 => typeof(TimeSpan),
        _ => typeof(object),
    };

    /// <summary>
    /// The declared size of a column as ADO.NET reports it: characters for character and
    /// graphic strings, bytes for binary strings, and the storage size for other types.
    /// The row buffer slot of a varying-length column includes its 2-byte length prefix.
    /// </summary>
    public static int ColumnSize(ColumnDef col) => (col.Type & ~1) switch
    {
        448 or 456 or 908 => col.Length - 2,       // VARCHAR, LONG VARCHAR, VARBINARY
        904 => col.Length - 2,                      // ROWID
        468 => col.Length / 2,                      // GRAPHIC
        464 or 472 => (col.Length - 2) / 2,         // VARGRAPHIC, LONG VARGRAPHIC
        404 or 408 or 988 or 960 or 964 or 2452 => col.LobMaxSize > 0 ? col.LobMaxSize : col.Length - 4, // BLOB, CLOB, XML
        412 or 968 => col.LobMaxSize > 0 ? col.LobMaxSize : (col.Length - 4) / 2, // DBCLOB
        _ => col.Length,
    };

    /// <summary>Whether the column type allows nulls: the low bit of the SQL type.</summary>
    public static bool IsNullable(ColumnDef col) => (col.Type & 1) == 1;

    /// <summary>The Db2 name of a column's data type.</summary>
    public static string TypeName(ColumnDef col) => (col.Type & ~1) switch
    {
        452 => col.Ccsid == BinaryCcsid ? "CHAR FOR BIT DATA" : "CHAR",
        448 => col.Ccsid == BinaryCcsid ? "VARCHAR FOR BIT DATA" : "VARCHAR",
        456 => "LONG VARCHAR",
        468 => "GRAPHIC",
        464 => "VARGRAPHIC",
        472 => "LONG VARGRAPHIC",
        912 => "BINARY",
        908 => "VARBINARY",
        904 => "ROWID",
        500 => "SMALLINT",
        496 => "INTEGER",
        492 => "BIGINT",
        480 => col.Length == 4 ? "REAL" : "DOUBLE",
        484 => "DECIMAL",
        488 => "NUMERIC",
        996 => "DECFLOAT",
        2436 => "BOOLEAN",
        384 => "DATE",
        388 => "TIME",
        392 => "TIMESTAMP",
        404 or 960 => "BLOB",
        408 or 964 => "CLOB",
        412 or 968 => "DBCLOB",
        988 or 2452 => "XML",
        396 => "DATALINK",
        _ => $"SQLTYPE {col.Type}",
    };

    // A varying-length value: a 2-byte count of units, then the data.
    private static ReadOnlySpan<byte> VaryingData(ReadOnlySpan<byte> cell, int bytesPerUnit)
    {
        if (cell.Length < 2) throw new InvalidDataException("Varying-length field is shorter than its length prefix.");
        int length = BinaryPrimitives.ReadUInt16BigEndian(cell) * bytesPerUnit;
        if (length > cell.Length - 2)
            throw new InvalidDataException($"Varying-length field declares {length} bytes but holds {cell.Length - 2}.");
        return cell.Slice(2, length);
    }

    private static ReadOnlySpan<byte> Exactly(ReadOnlySpan<byte> cell, int length)
        => cell.Length >= length ? cell[..length] : throw new InvalidDataException($"Field holds {cell.Length} bytes; {length} expected.");
}
