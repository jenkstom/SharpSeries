using SharpSeries.Data;

namespace SharpSeries.RecordAccess;

/// <summary>
/// The layout of a file's records: the format name, the fields in buffer order and the
/// key fields. Build one from the fields you know, or load it with
/// <see cref="LoadAsync"/> from the SQL catalog (QSYS2.SYSFILES, SYSCOLUMNS, SYSKEYS,
/// SYSKEYCST) over a <see cref="Db2Connection"/>.
/// </summary>
public sealed class RecordFormat
{
    private readonly Dictionary<string, int> _index = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>Creates a format; field offsets follow the order given.</summary>
    /// <param name="name">The record format name (for an SQL table, its system name).</param>
    /// <param name="fields">The fields in buffer order.</param>
    /// <param name="keyFieldNames">The key fields in key order, for keyed reads.</param>
    public RecordFormat(string name, IEnumerable<RecordField> fields, IEnumerable<string>? keyFieldNames = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        Name = name.Trim().ToUpperInvariant();
        var list = fields.ToList();
        if (list.Count == 0) throw new ArgumentException("A record format needs at least one field.", nameof(fields));
        int offset = 0;
        for (int i = 0; i < list.Count; i++)
        {
            if (!_index.TryAdd(list[i].Name, i)) throw new ArgumentException($"Field {list[i].Name} appears twice.", nameof(fields));
            list[i].Offset = offset;
            offset += list[i].ByteLength;
        }
        Fields = list;
        RecordLength = offset;
        var keys = new List<RecordField>();
        foreach (var key in keyFieldNames ?? Array.Empty<string>())
            keys.Add(list[IndexOf(key)]);
        KeyFields = keys;
    }

    /// <summary>The record format name.</summary>
    public string Name { get; }

    /// <summary>The fields in buffer order.</summary>
    public IReadOnlyList<RecordField> Fields { get; }

    /// <summary>The key fields in key order; empty for an arrival-sequence file.</summary>
    public IReadOnlyList<RecordField> KeyFields { get; }

    /// <summary>The record length in bytes (excluding the null map).</summary>
    public int RecordLength { get; }

    /// <summary>The position of a field, or an exception when there is no such field.</summary>
    public int IndexOf(string fieldName)
        => _index.TryGetValue(fieldName.Trim(), out int i) ? i
            : throw new ArgumentException($"Record format {Name} has no field {fieldName}.", nameof(fieldName));

    /// <summary>The field with this name.</summary>
    public RecordField this[string fieldName] => Fields[IndexOf(fieldName)];

    /// <summary>
    /// Reads a file's format from the SQL catalog. Works for physical files, SQL tables,
    /// views and logical files the catalog describes, and SQL indexes (which use their
    /// table's format with the index's keys). Keys come from SYSKEYS (indexes, keyed
    /// logical files) or, for a table, its primary key.
    /// </summary>
    /// <param name="connection">An open connection.</param>
    /// <param name="library">The library (system name).</param>
    /// <param name="file">The file (system name).</param>
    /// <param name="cancellationToken">Cancels the queries.</param>
    public static async Task<RecordFormat> LoadAsync(Db2Connection connection, string library, string file, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        library = library.Trim().ToUpperInvariant();
        file = file.Trim().ToUpperInvariant();

        string? formatName = null;
        int keyCount = 0;
        await using (var cmd = Command(connection,
            "SELECT FORMAT_NAME, COALESCE(NUMBER_KEY_FIELDS, 0) FROM QSYS2.SYSFILES WHERE SYSTEM_TABLE_SCHEMA = ? AND SYSTEM_TABLE_NAME = ?",
            library, file))
        await using (var r = (Db2DataReader)await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            if (!await r.ReadAsync(cancellationToken).ConfigureAwait(false))
                throw new RecordAccessException($"File {library}/{file} was not found in QSYS2.SYSFILES.");
            formatName = r.IsDBNull(0) ? file : r.GetString(0).Trim();
            keyCount = Convert.ToInt32(r.GetValue(1), System.Globalization.CultureInfo.InvariantCulture);
        }

        var fields = await LoadColumnsAsync(connection, library, file, cancellationToken).ConfigureAwait(false);
        if (fields.Count == 0)
        {
            // An SQL index: its records are its table's.
            string? baseLib = null, baseFile = null;
            await using (var cmd = Command(connection,
                "SELECT SYSTEM_TABLE_SCHEMA, SYSTEM_TABLE_NAME FROM QSYS2.SYSINDEXES WHERE SYSTEM_INDEX_SCHEMA = ? AND SYSTEM_INDEX_NAME = ?",
                library, file))
            await using (var r = (Db2DataReader)await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
            {
                if (await r.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    baseLib = r.GetString(0).Trim();
                    baseFile = r.GetString(1).Trim();
                }
            }
            if (baseLib != null && baseFile != null)
                fields = await LoadColumnsAsync(connection, baseLib, baseFile, cancellationToken).ConfigureAwait(false);
            if (fields.Count == 0)
                throw new RecordAccessException($"No columns were found for {library}/{file} in QSYS2.SYSCOLUMNS. Build the RecordFormat yourself.");
        }

        var keys = new List<string>();
        if (keyCount > 0)
        {
            keys = await LoadNamesAsync(connection,
                "SELECT SYSTEM_COLUMN_NAME FROM QSYS2.SYSKEYS WHERE SYSTEM_INDEX_SCHEMA = ? AND SYSTEM_INDEX_NAME = ? ORDER BY ORDINAL_POSITION",
                library, file, cancellationToken).ConfigureAwait(false);
            if (keys.Count == 0)
            {
                keys = await LoadNamesAsync(connection,
                    "SELECT K.SYSTEM_COLUMN_NAME FROM QSYS2.SYSKEYCST K JOIN QSYS2.SYSCST C " +
                    "ON C.CONSTRAINT_SCHEMA = K.CONSTRAINT_SCHEMA AND C.CONSTRAINT_NAME = K.CONSTRAINT_NAME " +
                    "WHERE C.CONSTRAINT_TYPE = 'PRIMARY KEY' AND K.SYSTEM_TABLE_SCHEMA = ? AND K.SYSTEM_TABLE_NAME = ? ORDER BY K.ORDINAL_POSITION",
                    library, file, cancellationToken).ConfigureAwait(false);
            }
            if (keys.Count > keyCount) keys = keys.Take(keyCount).ToList();
        }
        return new RecordFormat(formatName ?? file, fields, keys);
    }

    private static async Task<List<RecordField>> LoadColumnsAsync(Db2Connection connection, string library, string file, CancellationToken ct)
    {
        var fields = new List<RecordField>();
        await using var cmd = Command(connection,
            "SELECT SYSTEM_COLUMN_NAME, DATA_TYPE, LENGTH, COALESCE(NUMERIC_SCALE, 0), COALESCE(CCSID, 0), IS_NULLABLE " +
            "FROM QSYS2.SYSCOLUMNS WHERE SYSTEM_TABLE_SCHEMA = ? AND SYSTEM_TABLE_NAME = ? ORDER BY ORDINAL_POSITION",
            library, file);
        await using var r = (Db2DataReader)await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        var inv = System.Globalization.CultureInfo.InvariantCulture;
        while (await r.ReadAsync(ct).ConfigureAwait(false))
        {
            string name = r.GetString(0).Trim();
            string dataType = r.GetString(1).Trim();
            int length = Convert.ToInt32(r.GetValue(2), inv);
            int scale = Convert.ToInt32(r.GetValue(3), inv);
            int ccsid = Convert.ToInt32(r.GetValue(4), inv);
            bool nullable = r.GetString(5).Trim() == "Y";
            fields.Add(FromCatalog(name, dataType, length, scale, ccsid, nullable));
        }
        return fields;
    }

    /// <summary>Maps a QSYS2.SYSCOLUMNS row to a field.</summary>
    internal static RecordField FromCatalog(string name, string dataType, int length, int scale, int ccsid, bool nullable)
    {
        bool bitData = ccsid == 65535 || ccsid == 0;
        int textCcsid = bitData ? 37 : ccsid;
        return dataType switch
        {
            "CHAR" when bitData => new RecordField(name, RecordFieldType.Binary, length, nullable: nullable),
            "VARCHAR" when bitData => new RecordField(name, RecordFieldType.VarBinary, length, nullable: nullable),
            "CHAR" => new RecordField(name, RecordFieldType.Char, length, ccsid: textCcsid, nullable: nullable),
            "VARCHAR" => new RecordField(name, RecordFieldType.VarChar, length, ccsid: textCcsid, nullable: nullable),
            "GRAPHIC" or "NCHAR" => new RecordField(name, RecordFieldType.Graphic, length, ccsid: textCcsid, nullable: nullable),
            "VARGRAPHIC" or "NVARCHAR" or "VARG" => new RecordField(name, RecordFieldType.VarGraphic, length, ccsid: textCcsid, nullable: nullable),
            "BINARY" => new RecordField(name, RecordFieldType.Binary, length, nullable: nullable),
            "VARBINARY" or "VARBIN" => new RecordField(name, RecordFieldType.VarBinary, length, nullable: nullable),
            "DECIMAL" => new RecordField(name, RecordFieldType.Packed, length, scale, nullable: nullable),
            "NUMERIC" => new RecordField(name, RecordFieldType.Zoned, length, scale, nullable: nullable),
            "SMALLINT" => new RecordField(name, RecordFieldType.SmallInt, nullable: nullable),
            "INTEGER" => new RecordField(name, RecordFieldType.Integer, nullable: nullable),
            "BIGINT" => new RecordField(name, RecordFieldType.BigInt, nullable: nullable),
            "REAL" => new RecordField(name, RecordFieldType.Real, nullable: nullable),
            "FLOAT" or "DOUBLE" => new RecordField(name, length == 4 ? RecordFieldType.Real : RecordFieldType.Double, nullable: nullable),
            "DATE" => new RecordField(name, RecordFieldType.Date, ccsid: textCcsid, nullable: nullable),
            "TIME" => new RecordField(name, RecordFieldType.Time, ccsid: textCcsid, nullable: nullable),
            "TIMESTMP" or "TIMESTAMP" => new RecordField(name, RecordFieldType.Timestamp, 0, scale, textCcsid, nullable),
            _ => throw new NotSupportedException($"Column {name} has type {dataType}, which record-level access does not support (LOB, XML, DATALINK, ROWID and DECFLOAT are not handled)."),
        };
    }

    private static async Task<List<string>> LoadNamesAsync(Db2Connection connection, string sql, string library, string file, CancellationToken ct)
    {
        var names = new List<string>();
        await using var cmd = Command(connection, sql, library, file);
        await using var r = (Db2DataReader)await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await r.ReadAsync(ct).ConfigureAwait(false)) names.Add(r.GetString(0).Trim());
        return names;
    }

    private static Db2Command Command(Db2Connection connection, string sql, params string[] values)
    {
        var cmd = new Db2Command(sql, connection);
        foreach (var v in values) cmd.Parameters.Add(new Db2Parameter { Value = v });
        return cmd;
    }
}
