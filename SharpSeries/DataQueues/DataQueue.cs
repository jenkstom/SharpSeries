using SharpSeries.Encoding;
using SharpSeries.HostServer;

namespace SharpSeries.DataQueues;

/// <summary>
/// Represents an IBM i data queue (*DTAQ object). Supports non-keyed (FIFO/LIFO)
/// queues; for keyed queues use <see cref="KeyedDataQueue"/>.
/// This class creates, deletes and clears the queue, and writes, reads and peeks its
/// entries. Every operation has a synchronous form, which blocks on the asynchronous one.
/// </summary>
public class DataQueue
{
    /// <summary>The connection used for all operations on this queue.</summary>
    protected readonly DataQueueConnection Connection;

    /// <summary>The EBCDIC, space-padded 10-byte queue name used in request templates.</summary>
    protected readonly byte[] _nameBytes;

    /// <summary>The EBCDIC, space-padded 10-byte library used in request templates.</summary>
    protected readonly byte[] _libraryBytes;

    /// <summary>
    /// Initializes a data queue reference.
    /// </summary>
    /// <param name="connection">An open <see cref="DataQueueConnection"/>.</param>
    /// <param name="name">The data queue name (max 10 characters).</param>
    /// <param name="library">
    /// The library containing the queue (max 10 characters), or *LIBL / *CURLIB.
    /// </param>
    public DataQueue(DataQueueConnection connection, string name, string library = "*LIBL")
    {
        Connection = connection ?? throw new ArgumentNullException(nameof(connection));
        Name = name;
        Library = library;
        _nameBytes = DataQueueExecutor.EncodeObjectName(name);
        _libraryBytes = DataQueueExecutor.EncodeObjectName(library);
    }

    /// <summary>The name of the data queue.</summary>
    public string Name { get; }

    /// <summary>The library containing the data queue (*LIBL or *CURLIB allowed).</summary>
    public string Library { get; }

    /// <summary>
    /// Writes an entry to the queue, encoding the text with the connection's CCSID.
    /// </summary>
    public Task WriteAsync(string data, CancellationToken cancellationToken = default)
        => WriteAsync(CcsidConverter.GetBytes(Connection.Ccsid, data), cancellationToken);

    /// <summary>
    /// Writes a raw byte entry (at most 64512 bytes) to the queue.
    /// </summary>
    /// <exception cref="ArgumentException">The entry is longer than 64512 bytes.</exception>
    public Task WriteAsync(byte[] data, CancellationToken cancellationToken = default)
    {
        DataQueueExecutor.ValidateEntry(data);
        return Connection.Session.WriteAsync(_nameBytes, _libraryBytes, key: null, entry: data, cancellationToken);
    }

    /// <summary>
    /// Reads the oldest entry from the queue, removing it.
    /// </summary>
    /// <param name="waitSeconds">
    /// Number of seconds to wait when the queue is empty: 0 = do not wait,
    /// N = wait up to N seconds, -1 = wait indefinitely.
    /// </param>
    /// <param name="cancellationToken">Cancels the wait and the request.</param>
    /// <returns>The entry, or null when no entry arrived within the wait period.</returns>
    public async Task<DataQueueEntry?> ReadAsync(int waitSeconds = 0, CancellationToken cancellationToken = default)
    {
        ValidateWait(waitSeconds);
        var raw = await Connection.Session.ReadAsync(_nameBytes, _libraryBytes, new byte[2], waitSeconds, peek: false, key: null, cancellationToken).ConfigureAwait(false);
        return raw == null ? null : DataQueueEntry.FromRaw(raw);
    }

    /// <summary>
    /// Reads the oldest entry from the queue without removing it.
    /// </summary>
    /// <param name="waitSeconds">
    /// Number of seconds to wait when the queue is empty: 0 = do not wait,
    /// N = wait up to N seconds, -1 = wait indefinitely.
    /// </param>
    /// <param name="cancellationToken">Cancels the wait and the request.</param>
    /// <returns>The entry, or null when no entry arrived within the wait period.</returns>
    public async Task<DataQueueEntry?> PeekAsync(int waitSeconds = 0, CancellationToken cancellationToken = default)
    {
        ValidateWait(waitSeconds);
        var raw = await Connection.Session.ReadAsync(_nameBytes, _libraryBytes, new byte[2], waitSeconds, peek: true, key: null, cancellationToken).ConfigureAwait(false);
        return raw == null ? null : DataQueueEntry.FromRaw(raw);
    }

    /// <summary>
    /// Retrieves the attributes of the queue (max entry length, type, key length,
    /// sender information, description).
    /// </summary>
    public Task<DataQueueAttributes> GetAttributesAsync(CancellationToken cancellationToken = default)
        => Connection.Session.GetAttributesAsync(_nameBytes, _libraryBytes, cancellationToken);

    /// <summary>
    /// Creates the queue as a FIFO or LIFO queue whose entries are up to
    /// <paramref name="maxEntryLength"/> bytes (1 to 64512), as CRTDTAQ does.
    /// </summary>
    public Task CreateAsync(int maxEntryLength, DataQueueCreateOptions? options = null, CancellationToken cancellationToken = default)
        => CreateCoreAsync(maxEntryLength, keyLength: 0, options, cancellationToken);

    /// <summary>Synchronous form of <see cref="CreateAsync(int, DataQueueCreateOptions?, CancellationToken)"/>.</summary>
    public void Create(int maxEntryLength, DataQueueCreateOptions? options = null)
        => CreateAsync(maxEntryLength, options).GetAwaiter().GetResult();

    /// <summary>Creates the queue; a non-zero key length makes it a keyed queue.</summary>
    protected Task CreateCoreAsync(int maxEntryLength, int keyLength, DataQueueCreateOptions? options, CancellationToken cancellationToken)
    {
        if (maxEntryLength < 1 || maxEntryLength > DataQueueExecutor.MaxEntryLength)
            throw new ArgumentOutOfRangeException(nameof(maxEntryLength), maxEntryLength, $"The maximum entry length must be 1 to {DataQueueExecutor.MaxEntryLength} bytes.");
        if (Library is "*LIBL")
            throw new InvalidOperationException("A data queue is created in a named library or *CURLIB, not *LIBL.");
        options ??= new DataQueueCreateOptions();
        if (options.Description.Length > 50)
            throw new ArgumentException("The description is at most 50 characters.", nameof(options));
        byte authority = options.Authority switch
        {
            DataQueueAuthority.All => 0xF0,
            DataQueueAuthority.Change => 0xF1,
            DataQueueAuthority.Exclude => 0xF2,
            DataQueueAuthority.Use => 0xF3,
            _ => 0xF4,
        };
        byte type = keyLength > 0 ? (byte)0xF2 : options.Lifo ? (byte)0xF1 : (byte)0xF0;
        byte[] description = CcsidConverter.GetBytes(Connection.Ccsid, options.Description);
        if (description.Length > 50)
            throw new ArgumentException("The description is longer than 50 bytes in the connection's CCSID.", nameof(options));
        byte[] padded = new byte[50];
        padded.AsSpan().Fill(0x40);
        description.CopyTo(padded, 0);
        return Connection.Session.CreateAsync(_nameBytes, _libraryBytes, maxEntryLength, authority, options.SaveSenderInformation, type, keyLength, options.ForceToAuxiliaryStorage, padded, cancellationToken);
    }

    /// <summary>Deletes the queue (DLTDTAQ).</summary>
    public Task DeleteAsync(CancellationToken cancellationToken = default)
        => Connection.Session.DeleteAsync(_nameBytes, _libraryBytes, cancellationToken);

    /// <summary>Synchronous form of <see cref="DeleteAsync"/>.</summary>
    public void Delete() => DeleteAsync().GetAwaiter().GetResult();

    /// <summary>Removes every entry from the queue.</summary>
    public Task ClearAsync(CancellationToken cancellationToken = default)
        => Connection.Session.ClearAsync(_nameBytes, _libraryBytes, key: null, cancellationToken);

    /// <summary>Synchronous form of <see cref="ClearAsync(CancellationToken)"/>.</summary>
    public void Clear() => ClearAsync().GetAwaiter().GetResult();

    /// <summary>Whether the queue exists: false if the server reports it, or its library, missing.</summary>
    public async Task<bool> ExistsAsync(CancellationToken cancellationToken = default)
    {
        try
        {
            await GetAttributesAsync(cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (DataQueueException ex) when (ex.MessageId is "CPF9801" or "CPF2105" or "CPF9810")
        {
            return false;
        }
    }

    /// <summary>Synchronous form of <see cref="ExistsAsync"/>.</summary>
    public bool Exists() => ExistsAsync().GetAwaiter().GetResult();

    /// <summary>Synchronous form of <see cref="WriteAsync(string, CancellationToken)"/>.</summary>
    public void Write(string data) => WriteAsync(data).GetAwaiter().GetResult();

    /// <summary>Synchronous form of <see cref="WriteAsync(byte[], CancellationToken)"/>.</summary>
    public void Write(byte[] data) => WriteAsync(data).GetAwaiter().GetResult();

    /// <summary>Synchronous form of <see cref="ReadAsync"/>.</summary>
    public DataQueueEntry? Read(int waitSeconds = 0) => ReadAsync(waitSeconds).GetAwaiter().GetResult();

    /// <summary>Synchronous form of <see cref="PeekAsync"/>.</summary>
    public DataQueueEntry? Peek(int waitSeconds = 0) => PeekAsync(waitSeconds).GetAwaiter().GetResult();

    /// <summary>Synchronous form of <see cref="GetAttributesAsync"/>.</summary>
    public DataQueueAttributes GetAttributes() => GetAttributesAsync().GetAwaiter().GetResult();

    /// <summary>
    /// Validates the wait argument against the server's accepted range.
    /// </summary>
    protected static void ValidateWait(int waitSeconds)
    {
        if (waitSeconds < -1)
            throw new ArgumentOutOfRangeException(nameof(waitSeconds), waitSeconds, "Wait must be 0 (no wait), a positive number of seconds, or -1 to wait indefinitely.");
    }
}
