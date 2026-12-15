using System.Buffers.Binary;
using SharpSeries.Data;
using SharpSeries.Logging;

namespace SharpSeries.RecordAccess;

/// <summary>How a <see cref="RecordFile"/> is opened.</summary>
public enum RecordFileAccess
{
    /// <summary>Read only; records are not locked.</summary>
    ReadOnly,
    /// <summary>Read, write, update and delete; a record read is locked until the next read, update or delete.</summary>
    ReadWrite,
}

/// <summary>How a keyed read compares the key.</summary>
public enum KeySearch
{
    /// <summary>The first record whose key equals the value.</summary>
    Equal,
    /// <summary>The first record whose key is greater than the value.</summary>
    After,
    /// <summary>The first record whose key is greater than or equal to the value.</summary>
    AtOrAfter,
    /// <summary>The last record whose key is less than the value.</summary>
    Before,
    /// <summary>The last record whose key is less than or equal to the value.</summary>
    AtOrBefore,
}

/// <summary>
/// Record-level access to an IBM i physical or logical file member over the DDM server
/// (port 446), like JTOpen's KeyedFile / SequentialFile: read sequentially or by key or
/// record number, write, update and delete records without SQL.
/// </summary>
/// <remarks>
/// <para>Uses the connection string keys Server, User ID, Password, Connection Timeout and
/// Encrypt of <see cref="Db2Connection"/>; the DDM port is <see cref="Port"/> (the
/// connection string's Port is the database server's and is not used here). Each open
/// file has its own connection, which is not pooled.</para>
/// <para>The record format comes from <see cref="RecordFormat.LoadAsync"/> (SQL catalog
/// over a database connection with the same connection string) unless you pass one.
/// Changes are not under commitment control: each write, update and delete is permanent.</para>
/// </remarks>
public sealed class RecordFile : IAsyncDisposable, IDisposable
{
    private static long s_declaredNames;
    private readonly Db2ConnectionStringBuilder _builder = new();
    private DdmSession? _session;
    private byte[] _dclName = Array.Empty<byte>();
    private byte[] _formatName = Array.Empty<byte>();
    private int _recordIncrement;
    private int _nullMapOffset;
    private bool _nullCapable;

    /// <summary>Creates a file object; call <see cref="OpenAsync(RecordFileAccess, CancellationToken)"/> to open it.</summary>
    /// <param name="connectionString">e.g. "Server=myhost;User ID=ME;Password=secret".</param>
    /// <param name="library">The library (system name).</param>
    /// <param name="file">The physical or logical file (system name).</param>
    /// <param name="member">The member; *FIRST by default.</param>
    public RecordFile(string connectionString, string library, string file, string member = "*FIRST")
    {
        _builder.ConnectionString = connectionString ?? string.Empty;
        ArgumentException.ThrowIfNullOrWhiteSpace(library);
        ArgumentException.ThrowIfNullOrWhiteSpace(file);
        Library = library.Trim().ToUpperInvariant();
        FileName = file.Trim().ToUpperInvariant();
        Member = string.IsNullOrWhiteSpace(member) ? "*FIRST" : member.Trim().ToUpperInvariant();
    }

    /// <summary>The library.</summary>
    public string Library { get; }

    /// <summary>The file.</summary>
    public string FileName { get; }

    /// <summary>The member.</summary>
    public string Member { get; }

    /// <summary>The DDM server port; 0 (default) means 446, or 448 with Encrypt=true.</summary>
    public int Port { get; set; }

    /// <summary>
    /// Opens the file in arrival sequence even when it is keyed (then keyed reads are not
    /// available). Default false: a format with key fields opens the keyed access path.
    /// </summary>
    public bool ArrivalSequence { get; set; }

    /// <summary>The record format; set by open.</summary>
    public RecordFormat? Format { get; private set; }

    /// <summary>The access the file was opened with.</summary>
    public RecordFileAccess Access { get; private set; }

    /// <summary>True while the file is open.</summary>
    public bool IsOpen => _session != null;

    /// <summary>The number of records in the member when it was opened.</summary>
    public int RecordCountAtOpen { get; private set; }

    private bool Keyed => !ArrivalSequence && Format is { KeyFields.Count: > 0 };

    private DdmSession Session
        => _session ?? throw new InvalidOperationException("The RecordFile is not open. Call OpenAsync first.");

    /// <summary>Opens the file, reading its record format from the SQL catalog.</summary>
    public async Task OpenAsync(RecordFileAccess access = RecordFileAccess.ReadOnly, CancellationToken cancellationToken = default)
    {
        if (_session != null) return;
        RecordFormat format;
        await using (var db = new Db2Connection(_builder.ConnectionString))
        {
            await db.OpenAsync(cancellationToken).ConfigureAwait(false);
            format = await RecordFormat.LoadAsync(db, Library, FileName, cancellationToken).ConfigureAwait(false);
        }
        await OpenAsync(format, access, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Opens the file with a record format you supply.</summary>
    public async Task OpenAsync(RecordFormat format, RecordFileAccess access = RecordFileAccess.ReadOnly, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(format);
        if (_session != null) return;
        var b = _builder;
        if (string.IsNullOrWhiteSpace(b.Server)) throw new InvalidOperationException("Connection string is missing 'Server'.");
        if (string.IsNullOrWhiteSpace(b.UserID)) throw new InvalidOperationException("Connection string is missing 'User ID'.");

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (b.ConnectionTimeout > 0) timeout.CancelAfter(TimeSpan.FromSeconds(b.ConnectionTimeout));
        var tls = b.TlsOptions;
        int port = Port > 0 ? Port : tls != null ? DdmProtocol.TlsPort : DdmProtocol.Port;
        var session = new DdmSession();
        try
        {
            try
            {
                await session.ConnectAsync(b.Server, port, tls, b.UserID, b.Password ?? string.Empty, timeout.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException($"Connecting to the DDM server on {b.Server}:{port} did not complete within {b.ConnectionTimeout} seconds ('Connection Timeout').");
            }
            Format = format;
            Access = access;
            await OpenFileAsync(session, cancellationToken).ConfigureAwait(false);
            _session = session;
        }
        catch
        {
            session.Dispose();
            throw;
        }
    }

    // Opens on an already signed-on session (unit tests).
    internal async Task AttachAsync(DdmSession session, RecordFormat format, RecordFileAccess access, CancellationToken ct = default)
    {
        Format = format;
        Access = access;
        await OpenFileAsync(session, ct).ConfigureAwait(false);
        _session = session;
    }

    private async Task OpenFileAsync(DdmSession session, CancellationToken ct)
    {
        var format = Format!;
        _dclName = DdmProtocol.DeclaredName(Interlocked.Increment(ref s_declaredNames) % 99_999_999);
        _formatName = DdmProtocol.Name10(format.Name);
        var ufcb = DdmProtocol.BuildUfcb(FileName, Library, Member, Access == RecordFileAccess.ReadWrite, Keyed, format.Name);
        Db2Logger.Trace($"[DDM] Opening {Library}/{FileName}({Member}) {Access}{(Keyed ? " keyed" : "")}");
        var reply = await session.ExchangeAsync(new[] { DdmProtocol.BuildOpen(session.NextCorrelation(), _dclName, ufcb) }, ct).ConfigureAwait(false);
        var opnfb = DdmSession.Expect(reply, DdmProtocol.S38OPNFB, $"Open {Library}/{FileName}");
        // S38OPNFB offsets (JTOpen DDMS38OpenFeedback, less the 10-byte DSS + LL/CP prefix).
        if (opnfb.Length < 82) throw new RecordAccessException("The DDM server sent a short open feedback area.");
        int recordLength = BinaryPrimitives.ReadUInt16BigEndian(opnfb.AsSpan(31));
        RecordCountAtOpen = BinaryPrimitives.ReadInt32BigEndian(opnfb.AsSpan(43));
        _recordIncrement = BinaryPrimitives.ReadUInt16BigEndian(opnfb.AsSpan(63));
        _nullCapable = (opnfb[79] & 0x40) != 0;
        _nullMapOffset = BinaryPrimitives.ReadUInt16BigEndian(opnfb.AsSpan(80));
        if (recordLength > 0 && recordLength != format.RecordLength)
            Db2Logger.Warn($"[DDM] {Library}/{FileName}: the server's record length is {recordLength} bytes, record format {format.Name} has {format.RecordLength}. Check the field types and lengths.");
    }

    /// <summary>Reads the first record, or null when the file is empty.</summary>
    public Task<Record?> ReadFirstAsync(CancellationToken cancellationToken = default) => GetAsync(DdmProtocol.TypeFirst, cancellationToken);

    /// <summary>Reads the last record, or null when the file is empty.</summary>
    public Task<Record?> ReadLastAsync(CancellationToken cancellationToken = default) => GetAsync(DdmProtocol.TypeLast, cancellationToken);

    /// <summary>Reads the next record, or null at end of file.</summary>
    public Task<Record?> ReadNextAsync(CancellationToken cancellationToken = default) => GetAsync(DdmProtocol.TypeNext, cancellationToken);

    /// <summary>Reads the previous record, or null at the start of the file.</summary>
    public Task<Record?> ReadPreviousAsync(CancellationToken cancellationToken = default) => GetAsync(DdmProtocol.TypePrevious, cancellationToken);

    /// <summary>Reads the record with this key (all or leading key fields), or null.</summary>
    public Task<Record?> ReadByKeyAsync(params object?[] key) => ReadByKeyAsync(key, KeySearch.Equal);

    /// <summary>Reads by key with a comparison; null when no record matches.</summary>
    public async Task<Record?> ReadByKeyAsync(object?[] key, KeySearch search, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        var session = Session;
        if (!Keyed) throw new InvalidOperationException($"{Library}/{FileName} is open in arrival sequence; keyed reads need a format with key fields.");
        byte type = search switch
        {
            KeySearch.Equal => DdmProtocol.KeyEqual,
            KeySearch.After => DdmProtocol.KeyAfter,
            KeySearch.AtOrAfter => DdmProtocol.KeyAtOrAfter,
            KeySearch.Before => DdmProtocol.KeyBefore,
            KeySearch.AtOrBefore => DdmProtocol.KeyAtOrBefore,
            _ => throw new ArgumentOutOfRangeException(nameof(search)),
        };
        var keyBytes = Record.KeyBytes(Format!, key);
        var request = DdmProtocol.BuildGetByKey(session.NextCorrelation(), _dclName, _formatName, type, Share, keyBytes, key.Length);
        var reply = await session.ExchangeAsync(new[] { request }, cancellationToken).ConfigureAwait(false);
        return ParseRead(reply, "Read by key");
    }

    /// <summary>Reads the record with this relative record number, or null when there is none.</summary>
    public async Task<Record?> ReadByRecordNumberAsync(int recordNumber, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(recordNumber);
        var session = Session;
        var request = DdmProtocol.BuildGetByRecordNumber(session.NextCorrelation(), _dclName, _formatName, Share, recordNumber);
        var reply = await session.ExchangeAsync(new[] { request }, cancellationToken).ConfigureAwait(false);
        return ParseRead(reply, "Read by record number");
    }

    /// <summary>Positions before the first record, so the next ReadNext reads it.</summary>
    public Task PositionBeforeFirstAsync(CancellationToken cancellationToken = default) => PositionAsync(DdmProtocol.TypeFirst, cancellationToken);

    /// <summary>Positions after the last record, so the next ReadPrevious reads it.</summary>
    public Task PositionAfterLastAsync(CancellationToken cancellationToken = default) => PositionAsync(DdmProtocol.TypeLast, cancellationToken);

    /// <summary>A new empty record in the file's format.</summary>
    public Record NewRecord() => new(Format ?? throw new InvalidOperationException("The RecordFile is not open."));

    /// <summary>Adds a record to the end of the member (or by key for a keyed file).</summary>
    public async Task WriteAsync(Record record, CancellationToken cancellationToken = default)
    {
        var session = RequireWrite(record);
        var (data, nulls) = record.ToBytes();
        ushort corr = session.NextCorrelation();
        var reply = await session.ExchangeAsync(new[]
        {
            DdmProtocol.BuildNameOnly(corr, DdmProtocol.S38PUTM, _dclName, chained: true),
            Buffer(corr, data, nulls),
        }, cancellationToken).ConfigureAwait(false);
        CheckIofbOnly(reply, "Write");
    }

    /// <summary>Replaces the record last read (which ReadWrite access has locked).</summary>
    public async Task UpdateCurrentAsync(Record record, CancellationToken cancellationToken = default)
    {
        var session = RequireWrite(record);
        var (data, nulls) = record.ToBytes();
        ushort corr = session.NextCorrelation();
        var reply = await session.ExchangeAsync(new[]
        {
            DdmProtocol.BuildOptionCommand(corr, DdmProtocol.S38UPDAT, _dclName, DdmProtocol.TypeSame, DdmProtocol.ShareUpdate,
                DdmProtocol.DataRecord, DdmProtocol.OperUpdate, chained: true),
            Buffer(corr, data, nulls),
        }, cancellationToken).ConfigureAwait(false);
        CheckIofbOnly(reply, "Update");
    }

    /// <summary>Deletes the record last read.</summary>
    public async Task DeleteCurrentAsync(CancellationToken cancellationToken = default)
    {
        var session = Session;
        if (Access != RecordFileAccess.ReadWrite) throw new InvalidOperationException("Open the file with RecordFileAccess.ReadWrite to delete records.");
        var reply = await session.ExchangeAsync(new[] { DdmProtocol.BuildNameOnly(session.NextCorrelation(), DdmProtocol.S38DEL, _dclName, chained: false) },
            cancellationToken).ConfigureAwait(false);
        CheckIofbOnly(reply, "Delete");
    }

    /// <summary>Closes the file and the connection.</summary>
    public async Task CloseAsync(CancellationToken cancellationToken = default)
    {
        var session = _session;
        if (session == null) return;
        _session = null;
        try
        {
            if (session.IsAlive)
            {
                var reply = await session.ExchangeAsync(new[] { DdmProtocol.BuildClose(session.NextCorrelation(), _dclName) }, cancellationToken).ConfigureAwait(false);
                foreach (var obj in DdmProtocol.ParseObjects(reply[0].AsSpan(6)))
                {
                    if (obj.CodePoint == DdmProtocol.S38MSGRM && DdmProtocol.ParseMessage(obj.Data) is { Severity: > 0 } m)
                        Db2Logger.Warn($"[DDM] Close of {Library}/{FileName}: {m.Id} {m.Text}");
                }
            }
        }
        catch (Exception ex) when (ex is IOException or RecordAccessException)
        {
            Db2Logger.Debug($"[DDM] Close of {Library}/{FileName} failed: {ex.Message}");
        }
        finally
        {
            session.Dispose();
        }
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync() => await CloseAsync().ConfigureAwait(false);

    /// <inheritdoc/>
    public void Dispose()
    {
        var session = _session;
        _session = null;
        session?.Dispose();
    }

    private byte Share => Access == RecordFileAccess.ReadWrite ? DdmProtocol.ShareUpdate : DdmProtocol.ShareRead;

    private DdmSession RequireWrite(Record record)
    {
        ArgumentNullException.ThrowIfNull(record);
        var session = Session;
        if (Access != RecordFileAccess.ReadWrite) throw new InvalidOperationException("Open the file with RecordFileAccess.ReadWrite to change records.");
        if (record.Format.RecordLength != Format!.RecordLength)
            throw new ArgumentException("The record's format does not match the file's.", nameof(record));
        return session;
    }

    private byte[] Buffer(ushort correlation, byte[] data, bool[] nulls)
    {
        int slot = Math.Max(_recordIncrement, data.Length);
        if (slot + 4 > 0x7FFF) throw new NotSupportedException("Records longer than 32 KB are not supported.");
        return DdmProtocol.BuildRecordBuffer(correlation, data, slot, nulls);
    }

    private async Task<Record?> GetAsync(byte type, CancellationToken ct)
    {
        var session = Session;
        var request = DdmProtocol.BuildOptionCommand(session.NextCorrelation(), DdmProtocol.S38GET, _dclName, type, Share,
            DdmProtocol.DataRecord, DdmProtocol.OperGet);
        var reply = await session.ExchangeAsync(new[] { request }, ct).ConfigureAwait(false);
        return ParseRead(reply, "Read");
    }

    private async Task PositionAsync(byte type, CancellationToken ct)
    {
        var session = Session;
        ushort corr = session.NextCorrelation();
        var reply = await session.ExchangeAsync(new[]
        {
            DdmProtocol.BuildOptionCommand(corr, DdmProtocol.S38FEOD, _dclName, type, DdmProtocol.ShareReadRelease,
                DdmProtocol.NoData, DdmProtocol.OperGet, chained: true),
            DdmProtocol.BuildEmptyBuffer(corr),
        }, ct).ConfigureAwait(false);
        var first = DdmProtocol.ParseObjects(reply[0].AsSpan(6));
        if (first.Count == 0 || first[0].CodePoint != DdmProtocol.S38IOFB)
            throw DdmSession.ErrorFrom(reply, "Position");
        // A CPF5001 (end of file) message after the feedback is expected.
        foreach (var dss in reply)
            foreach (var obj in DdmProtocol.ParseObjects(dss.AsSpan(6)))
                if (obj.CodePoint == DdmProtocol.S38MSGRM && DdmProtocol.ParseMessage(obj.Data) is { Id: not null and not "CPF5001" } m && m.Severity > 0)
                    throw new RecordAccessException($"Position failed: {m.Id}: {m.Text}", m.Id, obj.CodePoint);
    }

    /// <summary>
    /// A read reply is S38BUF (the record) then S38IOFB, or S38IOFB then an S38MSGRM:
    /// CPF5001 / CPF5006 (end of file, not found) give null, other messages throw.
    /// </summary>
    private Record? ParseRead(List<byte[]> reply, string request)
    {
        var objects = reply.SelectMany(d => DdmProtocol.ParseObjects(d.AsSpan(6))).ToList();
        if (objects.Count == 0) throw DdmSession.ErrorFrom(reply, request);
        if (objects[0].CodePoint == DdmProtocol.S38IOFB)
        {
            var msg = objects.FirstOrDefault(o => o.CodePoint == DdmProtocol.S38MSGRM);
            if (msg.Data != null && DdmProtocol.ParseMessage(msg.Data).Id is "CPF5001" or "CPF5006") return null;
            throw DdmSession.ErrorFrom(reply, request);
        }
        if (objects[0].CodePoint != DdmProtocol.S38BUF) throw DdmSession.ErrorFrom(reply, request);

        var buf = objects[0].Data;
        var format = Format!;
        if (buf.Length < format.RecordLength)
            throw new RecordAccessException($"{request}: the record from the server is {buf.Length} bytes, the format needs {format.RecordLength}.");
        var iofb = objects.FirstOrDefault(o => o.CodePoint == DdmProtocol.S38IOFB).Data;
        int recordNumber = 0;
        if (iofb is { Length: >= 59 })
            recordNumber = BinaryPrimitives.ReadInt32BigEndian(iofb.AsSpan(55));
        else if (iofb is { Length: >= 14 })
        {
            int recLen = BinaryPrimitives.ReadInt32BigEndian(iofb.AsSpan(10));
            if (recLen + 6 <= buf.Length) recordNumber = BinaryPrimitives.ReadInt32BigEndian(buf.AsSpan(recLen + 2));
        }
        ReadOnlySpan<byte> nullMap = default;
        if (_nullCapable && _nullMapOffset > 0 && _nullMapOffset + format.Fields.Count <= buf.Length)
            nullMap = buf.AsSpan(_nullMapOffset, format.Fields.Count);
        return Record.FromBytes(format, buf, nullMap, recordNumber);
    }

    private static void CheckIofbOnly(List<byte[]> reply, string request)
    {
        var objects = reply.SelectMany(d => DdmProtocol.ParseObjects(d.AsSpan(6))).ToList();
        if (objects.Count >= 1 && objects[0].CodePoint == DdmProtocol.S38IOFB &&
            objects.Skip(1).All(o => o.CodePoint != DdmProtocol.S38MSGRM || DdmProtocol.ParseMessage(o.Data).Severity == 0))
            return;
        throw DdmSession.ErrorFrom(reply, request);
    }
}
