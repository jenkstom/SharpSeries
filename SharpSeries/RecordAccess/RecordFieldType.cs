namespace SharpSeries.RecordAccess;

/// <summary>The data type of a field in a record format, as stored in the record buffer.</summary>
public enum RecordFieldType
{
    /// <summary>Fixed-length character (CHAR / DDS A). Length is in bytes.</summary>
    Char,
    /// <summary>Varying-length character: a 2-byte length then Length bytes.</summary>
    VarChar,
    /// <summary>Fixed-length graphic (UTF-16 / DBCS). Length is in characters.</summary>
    Graphic,
    /// <summary>Varying-length graphic: a 2-byte character count then Length characters.</summary>
    VarGraphic,
    /// <summary>Packed decimal (DECIMAL / DDS P). Length is the precision.</summary>
    Packed,
    /// <summary>Zoned decimal (NUMERIC / DDS S). Length is the precision.</summary>
    Zoned,
    /// <summary>2-byte binary integer.</summary>
    SmallInt,
    /// <summary>4-byte binary integer.</summary>
    Integer,
    /// <summary>8-byte binary integer.</summary>
    BigInt,
    /// <summary>4-byte IEEE float (REAL).</summary>
    Real,
    /// <summary>8-byte IEEE float (DOUBLE / FLOAT).</summary>
    Double,
    /// <summary>DATE in *ISO format (10 bytes, yyyy-mm-dd).</summary>
    Date,
    /// <summary>TIME in *ISO format (8 bytes, hh.mm.ss).</summary>
    Time,
    /// <summary>TIMESTAMP (yyyy-mm-dd-hh.mm.ss.ffffff). Scale is the fractional digits.</summary>
    Timestamp,
    /// <summary>Fixed-length bytes (BINARY, CHAR FOR BIT DATA).</summary>
    Binary,
    /// <summary>Varying-length bytes (VARBINARY, VARCHAR FOR BIT DATA).</summary>
    VarBinary,
}
