namespace SharpSeries.RecordAccess;

/// <summary>
/// One record of a <see cref="RecordFormat"/>: field values as .NET objects. A null
/// field reads as null. Get one from a read, or from <see cref="RecordFile.NewRecord"/>
/// to write.
/// </summary>
public sealed class Record
{
    private readonly object?[] _values;

    /// <summary>Creates an empty record: every field null when nullable, else its default.</summary>
    public Record(RecordFormat format)
    {
        Format = format ?? throw new ArgumentNullException(nameof(format));
        _values = new object?[format.Fields.Count];
        var buffer = new byte[format.RecordLength];
        for (int i = 0; i < _values.Length; i++)
        {
            var f = format.Fields[i];
            if (f.Nullable) continue;
            f.WriteDefault(buffer);
            _values[i] = f.Decode(buffer);
        }
    }

    private Record(RecordFormat format, object?[] values, int recordNumber)
    {
        Format = format;
        _values = values;
        RecordNumber = recordNumber;
    }

    /// <summary>The record's format.</summary>
    public RecordFormat Format { get; }

    /// <summary>The relative record number the record was read from; 0 for a new record.</summary>
    public int RecordNumber { get; internal set; }

    /// <summary>A field's value by position; null when the field is null.</summary>
    public object? this[int index]
    {
        get => _values[index];
        set => _values[index] = value is DBNull ? null : value;
    }

    /// <summary>A field's value by name; null when the field is null.</summary>
    public object? this[string fieldName]
    {
        get => _values[Format.IndexOf(fieldName)];
        set => this[Format.IndexOf(fieldName)] = value;
    }

    /// <summary>True when the field is null.</summary>
    public bool IsNull(string fieldName) => _values[Format.IndexOf(fieldName)] is null;

    /// <summary>A field's value converted to <typeparamref name="T"/>.</summary>
    public T GetValue<T>(string fieldName)
    {
        object? v = this[fieldName];
        if (v is null) return default!;
        if (v is T t) return t;
        return (T)Convert.ChangeType(v, Nullable.GetUnderlyingType(typeof(T)) ?? typeof(T), System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>The values in field order.</summary>
    public IReadOnlyList<object?> Values => _values;

    /// <summary>Decodes a record buffer. <paramref name="nullMap"/> has one byte per field (0xF1 = null), or is empty.</summary>
    internal static Record FromBytes(RecordFormat format, ReadOnlySpan<byte> data, ReadOnlySpan<byte> nullMap, int recordNumber)
    {
        var values = new object?[format.Fields.Count];
        for (int i = 0; i < values.Length; i++)
        {
            if (i < nullMap.Length && nullMap[i] == 0xF1) continue;
            values[i] = format.Fields[i].Decode(data);
        }
        return new Record(format, values, recordNumber);
    }

    /// <summary>Encodes the record buffer and the null flags.</summary>
    internal (byte[] Data, bool[] Nulls) ToBytes()
    {
        var data = new byte[Format.RecordLength];
        var nulls = new bool[_values.Length];
        for (int i = 0; i < _values.Length; i++)
        {
            var f = Format.Fields[i];
            if (_values[i] is null)
            {
                if (!f.Nullable) throw new InvalidOperationException($"Field {f.Name} is not nullable; give it a value.");
                nulls[i] = true;
                f.WriteDefault(data);
            }
            else
            {
                f.Encode(_values[i], data);
            }
        }
        return (data, nulls);
    }

    /// <summary>The key fields' bytes, for a keyed read: values in key order.</summary>
    internal static byte[] KeyBytes(RecordFormat format, IReadOnlyList<object?> key)
    {
        if (format.KeyFields.Count == 0)
            throw new InvalidOperationException($"Record format {format.Name} has no key fields. Open a keyed file, or pass key field names to the RecordFormat.");
        if (key.Count == 0 || key.Count > format.KeyFields.Count)
            throw new ArgumentException($"Give 1 to {format.KeyFields.Count} key values.", nameof(key));
        int length = 0;
        for (int i = 0; i < key.Count; i++) length += format.KeyFields[i].ByteLength;
        var buffer = new byte[format.RecordLength];
        var result = new byte[length];
        int o = 0;
        for (int i = 0; i < key.Count; i++)
        {
            var f = format.KeyFields[i];
            f.Encode(key[i], buffer);
            buffer.AsSpan(f.Offset, f.ByteLength).CopyTo(result.AsSpan(o));
            o += f.ByteLength;
        }
        return result;
    }

    /// <inheritdoc/>
    public override string ToString()
        => string.Join(", ", Format.Fields.Select((f, i) => $"{f.Name}={_values[i] ?? "NULL"}"));
}
