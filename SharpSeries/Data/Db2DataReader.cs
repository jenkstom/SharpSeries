using System;
using System.Data.Common;
using SharpSeries.HostServer;
using SharpSeries.Encoding;
using SharpSeries.Types;
using System.Collections.Generic;

namespace SharpSeries.Data;

/// <summary>
/// Provides a way of reading a forward-only stream of rows from an IBM i Db2 database.
/// This class parses the raw network data returned by the database host server into .NET types.
/// </summary>
public class Db2DataReader : DbDataReader
#if !NET
    , IAsyncDisposable
#endif
{
#if !NET
    /// <summary>Disposes the object; on .NET Standard 2.0 the base class has no asynchronous disposal.</summary>
    public virtual ValueTask DisposeAsync()
    {
        Dispose();
        return default;
    }
#endif

    private bool _isClosed;
    private int _recordsAffected = -1; // -1 indicates a SELECT statement, as required by ADO.NET
    private QueryResult _result;
    private int _currentIndex = -1; // Pointer to the current row in the result set
    
    // Components required to fetch further blocks and close the server-side cursor
    private readonly HostServerConnectionManager? _manager;
    private bool? _hasRows;

    // The result sets of a procedure still to come after the current one.
    private int _resultSetsRemaining;

    // The session lease this reader belongs to; once its connection closes, the session
    // may belong to someone else and the reader must not talk to it.
    private readonly int _leaseGeneration;

    /// <summary>
    /// Initializes a new instance of the <see cref="Db2DataReader"/> class using the decoded query results.
    /// </summary>
    /// <param name="result">The structured result object containing column definitions and the first block of rows.</param>
    /// <param name="manager">
    /// The host server connection manager used to fetch further blocks and close the cursor.
    /// Without it, the reader returns only the rows already in <paramref name="result"/>.
    /// </param>
    /// <param name="cursorName">The name of the cursor on the server. Defaults to <see cref="QueryResult.CursorName"/>.</param>
    internal Db2DataReader(QueryResult result, HostServerConnectionManager? manager = null, string? cursorName = null)
        : this(result, manager, cursorName, runner: null)
    {
    }

    private readonly Func<Func<HostServerConnectionManager, CancellationToken, Task<object>>, CancellationToken, Task<object>>? _runner;

    internal Db2DataReader(QueryResult result, HostServerConnectionManager? manager, string? cursorName,
        Func<Func<HostServerConnectionManager, CancellationToken, Task<object>>, CancellationToken, Task<object>>? runner,
        bool rollbackOnClose = false, int resultSetsRemaining = 0)
    {
        _rollbackOnClose = rollbackOnClose;
        _result = result ?? new QueryResult();
        _manager = manager;
        if (cursorName != null) _result.CursorName = cursorName;
        _resultSetsRemaining = Math.Max(resultSetsRemaining, 0);
        _leaseGeneration = manager?.LeaseGeneration ?? 0;
        _runner = runner;
    }

    // One server call: through the command's timeout and cancel handling when there is one.
    private async Task<T> CallAsync<T>(Func<HostServerConnectionManager, CancellationToken, Task<T>> operation, CancellationToken cancellationToken)
    {
        if (_runner == null)
            return await operation(_manager!, cancellationToken).ConfigureAwait(false);
        return (T)await _runner(async (m, ct) => (object)(await operation(m, ct).ConfigureAwait(false))!, cancellationToken).ConfigureAwait(false);
    }

    private Task<bool> FetchAsync(CancellationToken cancellationToken)
        => CallAsync((m, ct) => m.FetchNextBlockAsync(_result, ct), cancellationToken);

    // A read-only query: end its unit of work with a rollback, undoing anything a function changed.
    private readonly bool _rollbackOnClose;

    // LOB values read through locators for the current row, by ordinal.
    private readonly Dictionary<int, object> _lobCache = new();

    // True while the connection that opened this reader still holds the session.
    private bool OwnsSession => _manager != null && _manager.LeaseGeneration == _leaseGeneration;

    /// <summary>
    /// Gets a value indicating the depth of nesting for the current row. Always 0 since Db2 doesn't support nested result sets.
    /// </summary>
    public override int Depth => 0;

    /// <summary>
    /// Gets a value indicating whether the data reader is closed.
    /// </summary>
    public override bool IsClosed => _isClosed;

    /// <summary>
    /// Gets the number of rows changed, inserted, or deleted by execution of the SQL statement.
    /// </summary>
    public override int RecordsAffected => _recordsAffected;

    /// <summary>
    /// Gets the number of columns in the current row.
    /// </summary>
    public override int FieldCount => _result.Columns.Count;

    /// <summary>
    /// Gets a value that indicates whether this <see cref="Db2DataReader"/> contains one or more rows.
    /// If the first block came back empty but more may follow, this fetches the next block.
    /// </summary>
    public override bool HasRows
    {
        get
        {
            if (_hasRows is bool known) return known;
            if (_currentIndex >= 0 || _result.Rows.Count > 0)
                return (_hasRows = true).Value;

            // Nothing read yet and nothing buffered: look ahead without consuming a row.
            while (CanFetch && !_result.IsLastBlock)
            {
                if (FetchAsync(CancellationToken.None).GetAwaiter().GetResult())
                    break;
            }
            return (_hasRows = _result.Rows.Count > 0).Value;
        }
    }

    private bool CanFetch
    {
        get
        {
            if (_manager == null || _isClosed) return false;
            if (!OwnsSession) throw new InvalidOperationException("The connection this reader belongs to has been closed.");
            return true;
        }
    }

    /// <summary>
    /// Releases the managed resources used by the <see cref="Db2DataReader"/> and optionally releases the unmanaged resources.
    /// </summary>
    protected override void Dispose(bool disposing)
    {
        if (!_isClosed) Close();
        base.Dispose(disposing);
    }

    /// <summary>
    /// Closes the <see cref="Db2DataReader"/> object, and its cursor on the server. It
    /// commits nothing: outside a transaction the session runs without commitment control,
    /// and inside one the unit of work is the transaction's. (A read-only connection's
    /// reader rolls back the unit of work it ran its query in.)
    /// </summary>
    public override void Close()
    {
        if (_isClosed) return;
        _isClosed = true;

        // If we have an active cursor and our connection still holds the session, tell the
        // server we're done. (Closing the connection already released the cursor.)
        if (_manager != null && OwnsSession && !_manager.IsBroken)
        {
            try
            {
                // A cursor is closed through the RPB that owns it; never "the latest" cursor,
                // which may belong to another reader.
                // A prepared command keeps its statement to run again; otherwise it goes too.
                bool keep = _result.StatementKept;
                if (_result.CursorName != null && _result.RpbId > 0 && !_result.CursorClosedByServer)
                    _manager.CloseCursorAsync(_result.CursorName, _result.RpbId,
                        keep ? HostServerConnectionManager.CursorReuse.Yes : HostServerConnectionManager.CursorReuse.No).GetAwaiter().GetResult();

                if (_result.RpbId > 0 && !keep)
                    _manager.DeleteRpbAsync(_result.RpbId).GetAwaiter().GetResult();

                if (!_manager.InTransaction && _rollbackOnClose)
                    _manager.RollbackAsync().GetAwaiter().GetResult();
            }
            catch (Exception ex)
            {
                // Don't throw from Close/Dispose. A transport failure has marked the session
                // broken, so it will not be pooled; the connection's Close releases leftovers.
                SharpSeries.Logging.Db2Logger.Warn($"[{nameof(Db2DataReader)}] Closing the cursor failed: {ex.Message}");
            }
        }
    }

    /// <summary>
    /// Advances the <see cref="Db2DataReader"/> to the next record, fetching the next
    /// block from the server when the buffered rows run out.
    /// </summary>
    /// <returns>True if there are more rows; otherwise false.</returns>
    public override bool Read() => ReadCoreAsync(CancellationToken.None).GetAwaiter().GetResult();

    /// <summary>
    /// Asynchronously advances the reader to the next record, fetching the next block
    /// from the server when the buffered rows run out.
    /// </summary>
    public override Task<bool> ReadAsync(CancellationToken cancellationToken) => ReadCoreAsync(cancellationToken);

    private async Task<bool> ReadCoreAsync(CancellationToken cancellationToken)
    {
        if (_isClosed)
            throw new InvalidOperationException("The data reader is closed.");
        if (_manager != null && !OwnsSession)
            throw new InvalidOperationException("The connection this reader belongs to has been closed.");

        _lobCache.Clear();
        if (_currentIndex + 1 < _result.Rows.Count)
        {
            _currentIndex++;
            return true;
        }

        // Buffered rows are used up: fetch until a block has rows or the server says it is done.
        // Each fetch runs under the command's CommandTimeout, like the statement itself.
        while (CanFetch && !_result.IsLastBlock)
        {
            if (await FetchAsync(cancellationToken).ConfigureAwait(false))
            {
                _currentIndex = 0;
                return true;
            }
        }

        _currentIndex = _result.Rows.Count; // Past the end: no current row
        return false;
    }

    /// <summary>
    /// Advances the reader to the next result set a stored procedure returned, closing the
    /// current one. Returns false when there are no more (and for a query, which has one).
    /// </summary>
    public override bool NextResult() => NextResultCoreAsync(CancellationToken.None).GetAwaiter().GetResult();

    /// <summary>
    /// Asynchronously advances the reader to the next result set a stored procedure
    /// returned. Each one opens under the command's CommandTimeout.
    /// </summary>
    public override Task<bool> NextResultAsync(CancellationToken cancellationToken) => NextResultCoreAsync(cancellationToken);

    private async Task<bool> NextResultCoreAsync(CancellationToken cancellationToken)
    {
        if (_isClosed)
            throw new InvalidOperationException("The data reader is closed.");
        if (_resultSetsRemaining <= 0 || !CanFetch)
            return false;

        _resultSetsRemaining--;
        _lobCache.Clear();
        _currentIndex = -1;
        _hasRows = null;
        await CallAsync(async (m, ct) => { await m.NextResultSetAsync(_result, ct).ConfigureAwait(false); return true; }, cancellationToken).ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// Gets the value of the specified column in its native format.
    /// This method is the core parsing engine that reads raw bytes from the network response 
    /// and converts them into appropriate .NET data types based on the column's SQL type code.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column as a .NET object.</returns>
    public override object GetValue(int ordinal)
    {
        if (IsNullCell(ordinal))
            return DBNull.Value;

        var col = Column(ordinal);
        if (_lobCache.TryGetValue(ordinal, out var cached))
            return cached;

        var cell = Cell(ordinal);
        try
        {
            var value = ColumnDecoder.Decode(col, cell.Span, ReadLocator(ordinal, col));
            if (ColumnDecoder.IsLob(col)) _lobCache[ordinal] = value;
            return value;
        }
        catch (OverflowException ex) when (ColumnDecoder.IsDecimal(col))
        {
            throw new OverflowException(
                $"Column {ordinal} ('{col.Name}', {ColumnDecoder.TypeName(col)}) holds {SafeExact(col, cell)}, which does not fit a .NET decimal. Read it with GetFieldValue<Db2Decimal>, GetFieldValue<BigInteger>, GetString or GetDouble.", ex);
        }
        catch (Exception ex) when (ex is InvalidDataException or FormatException)
        {
            throw new InvalidDataException($"Column {ordinal} ('{col.Name}', {ColumnDecoder.TypeName(col)}) holds data that cannot be read: {ex.Message}", ex);
        }
    }

    private static string SafeExact(ColumnDef col, ReadOnlyMemory<byte> cell)
    {
        try { return ColumnDecoder.DecodeExactDecimal(col, cell.Span).ToString(); }
        catch (Exception) { return "a value"; }
    }

    private Func<int, byte[]>? ReadLocator(int ordinal, ColumnDef col)
    {
        if (_manager == null) return null;
        bool graphic = (col.Type & ~1) == 968;
        return locator =>
        {
            if (!OwnsSession) throw new InvalidOperationException("The connection this reader belongs to has been closed.");
            // Column indexes in the Retrieve LOB Data request count from 1.
            return CallAsync((m, ct) => m.RetrieveLobAsync(locator, ordinal + 1, graphic, ct), CancellationToken.None).GetAwaiter().GetResult();
        };
    }

    private bool IsNullCell(int ordinal)
    {
        if (_currentIndex < 0 || _currentIndex >= _result.Rows.Count)
            throw new InvalidOperationException("No current row.");
        Column(ordinal);
        if (_currentIndex < _result.NullIndicators.Count)
        {
            var indicators = _result.NullIndicators[_currentIndex];
            // An indicator < 0 means the field value is DB NULL
            if (ordinal < indicators.Length && indicators[ordinal] < 0)
                return true;
        }
        return false;
    }

    // The raw bytes of a cell in the current row.
    private ReadOnlyMemory<byte> Cell(int ordinal)
    {
        var rowData = _result.Rows[_currentIndex];
        var col = _result.Columns[ordinal];

        // Calculate where our specific column's data starts in the continuous byte array for this row
        int offset = 0;
        for (int i = 0; i < ordinal; i++)
            offset += _result.Columns[i].Length;

        if (offset + col.Length > rowData.Length)
            throw new InvalidDataException($"Row data is {rowData.Length} bytes, too short for column {ordinal} ('{col.Name}').");
        return rowData.AsMemory(offset, col.Length);
    }

    /// <summary>
    /// Reads a DECIMAL, NUMERIC or DECFLOAT value exactly, however many digits it has
    /// (up to 63), including DECFLOAT's NaN and infinities.
    /// </summary>
    public Db2Decimal GetDb2Decimal(int ordinal)
    {
        if (IsNullCell(ordinal)) throw new InvalidCastException($"Column {ordinal} is null.");
        var col = Column(ordinal);
        if (!ColumnDecoder.IsDecimal(col))
            return Convert.ToDecimal(GetValue(ordinal), System.Globalization.CultureInfo.InvariantCulture);
        return ColumnDecoder.DecodeExactDecimal(col, Cell(ordinal).Span);
    }

    /// <summary>
    /// Reads a column as <typeparamref name="T"/>. Besides the column's own type, DECIMAL,
    /// NUMERIC and DECFLOAT columns can be read as <see cref="Db2Decimal"/>,
    /// <see cref="System.Numerics.BigInteger"/> (whole numbers), <see cref="string"/> and
    /// <see cref="double"/>, whatever their size.
    /// </summary>
    public override T GetFieldValue<T>(int ordinal)
    {
        var col = Column(ordinal);
        if (ColumnDecoder.IsDecimal(col) && (typeof(T) == typeof(Db2Decimal) || typeof(T) == typeof(System.Numerics.BigInteger)
            || typeof(T) == typeof(string) || typeof(T) == typeof(double)))
        {
            if (IsNullCell(ordinal)) throw new InvalidCastException($"Column {ordinal} is null.");
            var exact = ColumnDecoder.DecodeExactDecimal(col, Cell(ordinal).Span);
            object value = typeof(T) == typeof(Db2Decimal) ? exact
                : typeof(T) == typeof(System.Numerics.BigInteger) ? exact.ToBigInteger()
                : typeof(T) == typeof(string) ? exact.ToString()
                : exact.ToDouble();
            return (T)value;
        }
        if (typeof(T) == typeof(Db2Decimal))
            return (T)(object)GetDb2Decimal(ordinal);
        if (typeof(T) == typeof(DateOnly) || typeof(T) == typeof(TimeOnly) || typeof(T) == typeof(DateTimeOffset)
            || typeof(T) == typeof(DateOnly?) || typeof(T) == typeof(TimeOnly?) || typeof(T) == typeof(DateTimeOffset?))
        {
            if (IsDBNull(ordinal))
            {
                if (Nullable.GetUnderlyingType(typeof(T)) != null) return default!;
                throw new InvalidCastException($"Column {ordinal} is null.");
            }
            object value = GetValue(ordinal);
            var target = Nullable.GetUnderlyingType(typeof(T)) ?? typeof(T);
            object converted = (target.Name, value) switch
            {
                (nameof(DateOnly), DateTime d) => DateOnly.FromDateTime(d),
                (nameof(TimeOnly), TimeSpan t) => TimeOnly.FromTimeSpan(t),
                (nameof(TimeOnly), DateTime d) => TimeOnly.FromDateTime(d),
                (nameof(DateTimeOffset), DateTime d) => new DateTimeOffset(DateTime.SpecifyKind(d, DateTimeKind.Unspecified), TimeSpan.Zero),
                _ => throw new InvalidCastException($"Column {ordinal} ({value.GetType().Name}) cannot be read as {target.Name}."),
            };
            return (T)converted;
        }
        if (Nullable.GetUnderlyingType(typeof(T)) != null && IsDBNull(ordinal))
            return default!;
        return base.GetFieldValue<T>(ordinal);
    }

    /// <summary>
    /// Gets a value that indicates whether the column contains non-existent or missing values.
    /// </summary>
    public override bool IsDBNull(int ordinal)
    {
        if (_currentIndex < 0 || _currentIndex >= _result.NullIndicators.Count)
            return false;
            
        var indicators = _result.NullIndicators[_currentIndex];
        return ordinal < indicators.Length && indicators[ordinal] < 0;
    }

    /// <summary>
    /// Gets the name of the specified column.
    /// </summary>
    public override string GetName(int ordinal) => _result.Columns[ordinal].Name;

    /// <summary>
    /// Gets the column ordinal, given the name of the column: an exact match first, then a
    /// case-insensitive one. Throws <see cref="IndexOutOfRangeException"/> if there is none.
    /// </summary>
    public override int GetOrdinal(string name)
    {
        int index = _result.Columns.FindIndex(c => c.Name == name);
        if (index < 0)
            index = _result.Columns.FindIndex(c => string.Equals(c.Name, name, StringComparison.OrdinalIgnoreCase));
        return index >= 0 ? index : throw new IndexOutOfRangeException($"No column named '{name}'.");
    }

    /// <summary>
    /// Gets the Db2 name of the specified column's data type (CHAR, DECIMAL, TIMESTAMP, ...).
    /// </summary>
    public override string GetDataTypeName(int ordinal) => ColumnDecoder.TypeName(Column(ordinal));

    /// <summary>
    /// Gets the .NET <see cref="Type"/> that <see cref="GetValue"/> returns for the column.
    /// </summary>
    public override Type GetFieldType(int ordinal) => ColumnDecoder.FieldType(Column(ordinal));

    /// <summary>
    /// Describes the result's columns in the standard schema table layout, so that
    /// <see cref="System.Data.DataTable.Load(System.Data.IDataReader)"/> and
    /// <c>GetColumnSchema()</c> work. Base schema, table and column, and
    /// key and identity information, come from the server's extended column descriptors:
    /// they are filled for columns taken straight from a table, and empty for expressions.
    /// IsKey marks columns of a unique index (a primary key or unique constraint) on the
    /// base table; IsUnique marks a column that is on its own a unique key.
    /// </summary>
    public override System.Data.DataTable GetSchemaTable()
    {
        var table = new System.Data.DataTable("SchemaTable") { Locale = System.Globalization.CultureInfo.InvariantCulture };
        var columns = table.Columns;
        columns.Add(SchemaTableColumn.ColumnName, typeof(string));
        columns.Add(SchemaTableColumn.ColumnOrdinal, typeof(int));
        columns.Add(SchemaTableColumn.ColumnSize, typeof(int));
        columns.Add(SchemaTableColumn.NumericPrecision, typeof(short));
        columns.Add(SchemaTableColumn.NumericScale, typeof(short));
        columns.Add(SchemaTableColumn.DataType, typeof(Type));
        columns.Add(SchemaTableColumn.ProviderType, typeof(int));
        columns.Add(SchemaTableColumn.IsLong, typeof(bool));
        columns.Add(SchemaTableColumn.AllowDBNull, typeof(bool));
        columns.Add(SchemaTableColumn.IsUnique, typeof(bool));
        columns.Add(SchemaTableColumn.IsKey, typeof(bool));
        columns.Add(SchemaTableColumn.IsAliased, typeof(bool));
        columns.Add(SchemaTableColumn.IsExpression, typeof(bool));
        columns.Add(SchemaTableColumn.BaseSchemaName, typeof(string));
        columns.Add(SchemaTableColumn.BaseTableName, typeof(string));
        columns.Add(SchemaTableColumn.BaseColumnName, typeof(string));
        columns.Add(SchemaTableOptionalColumn.IsReadOnly, typeof(bool));
        columns.Add(SchemaTableOptionalColumn.IsAutoIncrement, typeof(bool));
        columns.Add("ColumnLabel", typeof(string));
        columns.Add("IsUpdatable", typeof(bool));
        columns.Add(SchemaTableOptionalColumn.ProviderSpecificDataType, typeof(Type));
        columns.Add("DataTypeName", typeof(string));
        columns.Add("Ccsid", typeof(int));

        for (int i = 0; i < _result.Columns.Count; i++)
        {
            var col = _result.Columns[i];
            int baseType = col.Type & ~1;
            bool numeric = baseType is 484 or 488 or 996;
            Type fieldType;
            string typeName;
            try { fieldType = ColumnDecoder.FieldType(col); typeName = ColumnDecoder.TypeName(col); }
            catch (NotSupportedException) { fieldType = typeof(object); typeName = $"SQL TYPE {baseType}"; }

            var row = table.NewRow();
            row[SchemaTableColumn.ColumnName] = col.Name;
            row[SchemaTableColumn.ColumnOrdinal] = i;
            row[SchemaTableColumn.ColumnSize] = ColumnDecoder.ColumnSize(col);
            row[SchemaTableColumn.NumericPrecision] = numeric ? (short)col.Precision : DBNull.Value;
            row[SchemaTableColumn.NumericScale] = numeric ? (short)col.Scale : DBNull.Value;
            row[SchemaTableColumn.DataType] = fieldType;
            row[SchemaTableColumn.ProviderType] = baseType;
            row[SchemaTableColumn.IsLong] = baseType is 456 or 472 || ColumnDecoder.IsLob(col);
            row[SchemaTableColumn.AllowDBNull] = ColumnDecoder.IsNullable(col);
            var flags = col.Flags;
            bool described = flags != null || col.BaseTableName != null;
            row[SchemaTableColumn.IsUnique] = flags is { } f1 && f1.HasFlag(ExtendedColumnFlags.LoneUniqueIndex);
            row[SchemaTableColumn.IsKey] = flags is { } f2 && (f2.HasFlag(ExtendedColumnFlags.PartOfUniqueIndex) || f2.HasFlag(ExtendedColumnFlags.LoneUniqueIndex));
            row[SchemaTableColumn.IsAliased] = col.BaseColumnName is { } bc ? !string.Equals(bc, col.Name, StringComparison.Ordinal) : DBNull.Value;
            row[SchemaTableColumn.IsExpression] = described ? col.BaseColumnName == null : DBNull.Value;
            row[SchemaTableColumn.BaseSchemaName] = (object?)col.BaseSchemaName ?? DBNull.Value;
            row[SchemaTableColumn.BaseTableName] = (object?)col.BaseTableName ?? DBNull.Value;
            row[SchemaTableColumn.BaseColumnName] = col.BaseColumnName ?? col.Name;
            row[SchemaTableOptionalColumn.IsReadOnly] = false; // so DataTable.Load leaves loaded columns editable
            row[SchemaTableOptionalColumn.IsAutoIncrement] = flags is { } f3 && f3.HasFlag(ExtendedColumnFlags.Identity);
            row["ColumnLabel"] = (object?)col.Label ?? DBNull.Value;
            row["IsUpdatable"] = col.Updatable is bool u ? u : DBNull.Value;
            row[SchemaTableOptionalColumn.ProviderSpecificDataType] = fieldType;
            row["DataTypeName"] = typeName;
            row["Ccsid"] = col.Ccsid;
            table.Rows.Add(row);
        }

        return table;
    }

    private ColumnDef Column(int ordinal)
        => ordinal >= 0 && ordinal < _result.Columns.Count ? _result.Columns[ordinal] : throw new ArgumentOutOfRangeException(nameof(ordinal));

    // Standard ADO.NET strongly-typed accessors.
    // These retrieve the value as an object using GetValue() and forcibly cast to expected types.
    
    /// <summary>The column as a string. Numbers and dates are formatted with the invariant culture.</summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <exception cref="InvalidCastException">The column is null, or holds binary data.</exception>
    public override string GetString(int ordinal)
    {
        if (ColumnDecoder.IsDecimal(Column(ordinal)) && !IsNullCell(ordinal))
            return GetFieldValue<string>(ordinal);
        var val = GetValue(ordinal);
        return val switch
        {
            string s => s,
            DBNull => throw new InvalidCastException("Column is null"),
            byte[] => throw new InvalidCastException($"Column {ordinal} holds binary data; use GetBytes or GetFieldValue<byte[]>."),
            _ => Convert.ToString(val, System.Globalization.CultureInfo.InvariantCulture)!,
        };
    }

    /// <summary>The column converted to <see cref="int"/>.</summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <exception cref="InvalidCastException">The column is null or cannot be converted.</exception>
    public override int GetInt32(int ordinal)
    {
        var val = GetValue(ordinal);
        if (val == DBNull.Value) throw new InvalidCastException("Column is null");
        return Convert.ToInt32(val);
    }

    /// <summary>The column converted to <see cref="short"/>.</summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <exception cref="InvalidCastException">The column is null or cannot be converted.</exception>
    public override short GetInt16(int ordinal)
    {
        var val = GetValue(ordinal);
        if (val == DBNull.Value) throw new InvalidCastException("Column is null");
        return Convert.ToInt16(val);
    }

    /// <summary>The column converted to <see cref="long"/>.</summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <exception cref="InvalidCastException">The column is null or cannot be converted.</exception>
    public override long GetInt64(int ordinal)
    {
        var val = GetValue(ordinal);
        if (val == DBNull.Value) throw new InvalidCastException("Column is null");
        return Convert.ToInt64(val);
    }

    /// <summary>The column converted to <see cref="byte"/>.</summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <exception cref="InvalidCastException">The column is null or cannot be converted.</exception>
    public override byte GetByte(int ordinal)
    {
        var val = GetValue(ordinal);
        if (val == DBNull.Value) throw new InvalidCastException("Column is null");
        return Convert.ToByte(val);
    }

    /// <summary>
    /// Copies bytes of a binary column into <paramref name="buffer"/>, or returns the
    /// column's length when <paramref name="buffer"/> is null.
    /// </summary>
    public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length)
    {
        if (GetValue(ordinal) is not byte[] data)
            throw new InvalidCastException($"Column {ordinal} is not binary.");
        return CopySegment(data, dataOffset, buffer, bufferOffset, length);
    }

    /// <summary>A read-only stream over a binary column's value (BLOB, VARBINARY, ...).</summary>
    public override Stream GetStream(int ordinal)
    {
        if (GetValue(ordinal) is not byte[] data)
            throw new InvalidCastException($"Column {ordinal} is not binary.");
        return new MemoryStream(data, writable: false);
    }

    /// <summary>A reader over a text column's value (CLOB, DBCLOB, XML, VARCHAR, ...); empty for null.</summary>
    public override TextReader GetTextReader(int ordinal)
    {
        if (IsDBNull(ordinal)) return new StringReader(string.Empty);
        if (GetValue(ordinal) is not string text)
            throw new InvalidCastException($"Column {ordinal} is not text.");
        return new StringReader(text);
    }

    /// <summary>The column converted to <see cref="char"/>.</summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <exception cref="InvalidCastException">The column is null or cannot be converted.</exception>
    public override char GetChar(int ordinal) => Convert.ToChar(GetValue(ordinal));

    /// <summary>
    /// Copies characters of a text column into <paramref name="buffer"/>, or returns the
    /// column's length when <paramref name="buffer"/> is null.
    /// </summary>
    public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length)
    {
        if (GetValue(ordinal) is not string text)
            throw new InvalidCastException($"Column {ordinal} is not text.");
        return CopySegment(text.ToCharArray(), dataOffset, buffer, bufferOffset, length);
    }

    private static long CopySegment<T>(T[] data, long dataOffset, T[]? buffer, int bufferOffset, int length)
    {
        if (buffer == null) return data.Length;
        if (dataOffset < 0 || dataOffset > data.Length) throw new ArgumentOutOfRangeException(nameof(dataOffset));
        int count = (int)Math.Min(length, data.Length - dataOffset);
        Array.Copy(data, dataOffset, buffer, bufferOffset, count);
        return count;
    }

    /// <summary>The column converted to <see cref="decimal"/>.</summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <exception cref="InvalidCastException">The column is null or cannot be converted.</exception>
    public override decimal GetDecimal(int ordinal)
    {
        var val = GetValue(ordinal);
        if (val == DBNull.Value) throw new InvalidCastException("Column is null");
        return Convert.ToDecimal(val);
    }

    /// <summary>The column converted to <see cref="double"/>.</summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <exception cref="InvalidCastException">The column is null or cannot be converted.</exception>
    public override double GetDouble(int ordinal)
    {
        if (ColumnDecoder.IsDecimal(Column(ordinal)) && !IsNullCell(ordinal))
            return GetFieldValue<double>(ordinal);
        var val = GetValue(ordinal);
        if (val == DBNull.Value) throw new InvalidCastException("Column is null");
        return Convert.ToDouble(val);
    }

    /// <summary>The column converted to <see cref="float"/>.</summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <exception cref="InvalidCastException">The column is null or cannot be converted.</exception>
    public override float GetFloat(int ordinal)
    {
        var val = GetValue(ordinal);
        if (val == DBNull.Value) throw new InvalidCastException("Column is null");
        return Convert.ToSingle(val);
    }

    /// <summary>The column converted to <see cref="DateTime"/>.</summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <exception cref="InvalidCastException">The column is null or cannot be converted.</exception>
    public override DateTime GetDateTime(int ordinal)
    {
        var val = GetValue(ordinal);
        if (val == DBNull.Value) throw new InvalidCastException("Column is null");
        return Convert.ToDateTime(val);
    }

    /// <summary>The column as a <see cref="Guid"/>.</summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <exception cref="InvalidCastException">The column does not hold a <see cref="Guid"/>.</exception>
    public override Guid GetGuid(int ordinal)
    {
        var val = GetValue(ordinal);
        if (val is Guid g) return g;
        throw new InvalidCastException("Column is not a Guid");
    }

    /// <summary>The column as a <see cref="bool"/>. A string column is true for "1", "Y" or "true" (case ignored) and false otherwise; a number is true when not zero.</summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <exception cref="InvalidCastException">The column is null or cannot be converted.</exception>
    public override bool GetBoolean(int ordinal)
    {
        var val = GetValue(ordinal);
        if (val == DBNull.Value) throw new InvalidCastException("Column is null");
        // Db2 generally operates heavily with 1/0 or Y/N rather than true boolean bits
        if (val is string s)
            return s == "1" || s.Equals("Y", StringComparison.OrdinalIgnoreCase) || s.Equals("true", StringComparison.OrdinalIgnoreCase);
        return Convert.ToBoolean(val);
    }

    /// <summary>Enumerates the remaining rows as <see cref="System.Data.Common.DbDataRecord"/>s; the reader stays open afterwards.</summary>
    public override System.Collections.IEnumerator GetEnumerator() => new DbEnumerator(this, closeReader: false);

    /// <summary>
    /// Populates an array of objects with the column values of the current record.
    /// </summary>
    public override int GetValues(object[] values)
    {
        int count = Math.Min(FieldCount, values.Length);
        for (int i = 0; i < count; i++)
            values[i] = GetValue(i);
        return count;
    }

    /// <summary>
    /// Gets the value of the specified column in its native format given the column ordinal.
    /// </summary>
    public override object this[int ordinal] => GetValue(ordinal);
    
    /// <summary>
    /// Gets the value of the specified column in its native format given the column name.
    /// </summary>
    public override object this[string name] => GetValue(GetOrdinal(name));
}
