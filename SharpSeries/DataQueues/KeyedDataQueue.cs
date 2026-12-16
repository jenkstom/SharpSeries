using SharpSeries.Encoding;
using SharpSeries.HostServer;

namespace SharpSeries.DataQueues;

/// <summary>
/// Represents a keyed IBM i data queue. Entries are written under a key (1-256 bytes)
/// and read back by key with a comparison operator (equal, greater than, etc.).
/// Keyed queues are always consumed first-in, first-out among matching entries.
/// </summary>
public class KeyedDataQueue : DataQueue
{
    /// <summary>
    /// Initializes a keyed data queue reference.
    /// </summary>
    /// <param name="connection">An open <see cref="DataQueueConnection"/>.</param>
    /// <param name="name">The data queue name (max 10 characters).</param>
    /// <param name="library">
    /// The library containing the queue (max 10 characters), or *LIBL / *CURLIB.
    /// </param>
    public KeyedDataQueue(DataQueueConnection connection, string name, string library = "*LIBL")
        : base(connection, name, library)
    {
    }

    /// <summary>
    /// Writes an entry under a text key, encoding both with the connection's CCSID.
    /// </summary>
    public Task WriteAsync(string key, string data, CancellationToken cancellationToken = default)
        => WriteAsync(EncodeKey(key), CcsidConverter.GetBytes(Connection.Ccsid, data), cancellationToken);

    /// <summary>
    /// Writes an entry (at most 64512 bytes) under a raw byte key (1 to 256 bytes).
    /// </summary>
    /// <exception cref="ArgumentException">The key or entry is outside the server's limits.</exception>
    public Task WriteAsync(byte[] key, byte[] data, CancellationToken cancellationToken = default)
    {
        ValidateKeyLength(key);
        DataQueueExecutor.ValidateEntry(data);
        return Connection.Session.WriteAsync(_nameBytes, _libraryBytes, key, data, cancellationToken);
    }

    /// <summary>
    /// Creates the queue as a keyed queue with keys of <paramref name="keyLength"/> bytes
    /// (1 to 256) and entries of up to <paramref name="maxEntryLength"/> bytes (1 to 64512).
    /// </summary>
    public Task CreateAsync(int keyLength, int maxEntryLength, DataQueueCreateOptions? options = null, CancellationToken cancellationToken = default)
    {
        if (keyLength < DataQueueExecutor.MinKeyLength || keyLength > DataQueueExecutor.MaxKeyLength)
            throw new ArgumentOutOfRangeException(nameof(keyLength), keyLength, $"Keys are {DataQueueExecutor.MinKeyLength} to {DataQueueExecutor.MaxKeyLength} bytes.");
        return CreateCoreAsync(maxEntryLength, keyLength, options, cancellationToken);
    }

    /// <summary>Synchronous form of <see cref="CreateAsync(int, int, DataQueueCreateOptions?, CancellationToken)"/>.</summary>
    public void Create(int keyLength, int maxEntryLength, DataQueueCreateOptions? options = null)
        => CreateAsync(keyLength, maxEntryLength, options).GetAwaiter().GetResult();

    /// <summary>Removes the entries with this text key, encoded with the connection's CCSID.</summary>
    public Task ClearAsync(string key, CancellationToken cancellationToken = default)
        => ClearAsync(EncodeKey(key), cancellationToken);

    /// <summary>Removes the entries with this key.</summary>
    public Task ClearAsync(byte[] key, CancellationToken cancellationToken = default)
    {
        ValidateKeyLength(key);
        return Connection.Session.ClearAsync(_nameBytes, _libraryBytes, key, cancellationToken);
    }

    /// <summary>Synchronous form of <see cref="ClearAsync(string, CancellationToken)"/>.</summary>
    public void Clear(string key) => ClearAsync(key).GetAwaiter().GetResult();

    /// <summary>Synchronous form of <see cref="ClearAsync(byte[], CancellationToken)"/>.</summary>
    public void Clear(byte[] key) => ClearAsync(key).GetAwaiter().GetResult();

    /// <summary>Synchronous form of <see cref="WriteAsync(string, string, CancellationToken)"/>.</summary>
    public void Write(string key, string data) => WriteAsync(key, data).GetAwaiter().GetResult();

    /// <summary>Synchronous form of <see cref="WriteAsync(byte[], byte[], CancellationToken)"/>.</summary>
    public void Write(byte[] key, byte[] data) => WriteAsync(key, data).GetAwaiter().GetResult();

    /// <summary>Synchronous form of <see cref="ReadAsync(string, KeySearchType, int, CancellationToken)"/>.</summary>
    public KeyedDataQueueEntry? Read(string key, KeySearchType searchType = KeySearchType.Equal, int waitSeconds = 0)
        => ReadAsync(key, searchType, waitSeconds).GetAwaiter().GetResult();

    /// <summary>Synchronous form of <see cref="ReadAsync(byte[], KeySearchType, int, CancellationToken)"/>.</summary>
    public KeyedDataQueueEntry? Read(byte[] key, KeySearchType searchType = KeySearchType.Equal, int waitSeconds = 0)
        => ReadAsync(key, searchType, waitSeconds).GetAwaiter().GetResult();

    /// <summary>Synchronous form of <see cref="PeekAsync(string, KeySearchType, int, CancellationToken)"/>.</summary>
    public KeyedDataQueueEntry? Peek(string key, KeySearchType searchType = KeySearchType.Equal, int waitSeconds = 0)
        => PeekAsync(key, searchType, waitSeconds).GetAwaiter().GetResult();

    /// <summary>Synchronous form of <see cref="PeekAsync(byte[], KeySearchType, int, CancellationToken)"/>.</summary>
    public KeyedDataQueueEntry? Peek(byte[] key, KeySearchType searchType = KeySearchType.Equal, int waitSeconds = 0)
        => PeekAsync(key, searchType, waitSeconds).GetAwaiter().GetResult();

    /// <summary>
    /// Reads the first entry matching the text key search, removing it from the queue.
    /// </summary>
    /// <param name="key">The key to search for, encoded with the connection's CCSID.</param>
    /// <param name="searchType">How candidate keys are compared to the search key.</param>
    /// <param name="waitSeconds">
    /// Number of seconds to wait when no entry matches: 0 = do not wait,
    /// N = wait up to N seconds, -1 = wait indefinitely.
    /// </param>
    /// <param name="cancellationToken">Cancels the wait and the request.</param>
    /// <returns>The entry, or null when none matched within the wait period.</returns>
    public Task<KeyedDataQueueEntry?> ReadAsync(string key, KeySearchType searchType = KeySearchType.Equal, int waitSeconds = 0, CancellationToken cancellationToken = default)
        => ReadAsync(EncodeKey(key), searchType, waitSeconds, cancellationToken);

    /// <summary>
    /// Reads the first entry matching the raw byte key search, removing it from the queue.
    /// </summary>
    public async Task<KeyedDataQueueEntry?> ReadAsync(byte[] key, KeySearchType searchType = KeySearchType.Equal, int waitSeconds = 0, CancellationToken cancellationToken = default)
        => (KeyedDataQueueEntry?)await ReadInternal(key, searchType, waitSeconds, peek: false, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Reads the first entry matching the text key search without removing it.
    /// </summary>
    public Task<KeyedDataQueueEntry?> PeekAsync(string key, KeySearchType searchType = KeySearchType.Equal, int waitSeconds = 0, CancellationToken cancellationToken = default)
        => PeekAsync(EncodeKey(key), searchType, waitSeconds, cancellationToken);

    /// <summary>
    /// Reads the first entry matching the raw byte key search without removing it.
    /// </summary>
    public async Task<KeyedDataQueueEntry?> PeekAsync(byte[] key, KeySearchType searchType = KeySearchType.Equal, int waitSeconds = 0, CancellationToken cancellationToken = default)
        => (KeyedDataQueueEntry?)await ReadInternal(key, searchType, waitSeconds, peek: true, cancellationToken).ConfigureAwait(false);

    private async Task<DataQueueEntry?> ReadInternal(byte[] key, KeySearchType searchType, int waitSeconds, bool peek, CancellationToken cancellationToken)
    {
        ValidateKeyLength(key);
        ValidateWait(waitSeconds);
        var raw = await Connection.Session.ReadAsync(_nameBytes, _libraryBytes, EncodeSearch(searchType), waitSeconds, peek, key, cancellationToken).ConfigureAwait(false);
        return raw == null ? null : DataQueueEntry.FromRaw(raw);
    }

    /// <summary>
    /// Encodes a text key with the connection's CCSID, validating the 1-256 byte length.
    /// </summary>
    protected byte[] EncodeKey(string key)
    {
        if (string.IsNullOrEmpty(key))
            throw new ArgumentException("Key cannot be null or empty.", nameof(key));

        byte[] keyBytes = CcsidConverter.GetBytes(Connection.Ccsid, key);
        ValidateKeyLength(keyBytes);
        return keyBytes;
    }

    /// <summary>
    /// Validates a raw key against the server's 1-256 byte limit.
    /// </summary>
    protected static void ValidateKeyLength(byte[] key) => DataQueueExecutor.ValidateKey(key);

    /// <summary>
    /// Encodes a search operator as the 2-byte EBCDIC operand the protocol expects
    /// (EQ, NE, LT, LE, GT, GE).
    /// </summary>
    internal static byte[] EncodeSearch(KeySearchType searchType)
        => searchType switch
        {
            KeySearchType.Equal => CcsidConverter.GetBytes(37, "EQ"),
            KeySearchType.NotEqual => CcsidConverter.GetBytes(37, "NE"),
            KeySearchType.LessThan => CcsidConverter.GetBytes(37, "LT"),
            KeySearchType.LessThanOrEqual => CcsidConverter.GetBytes(37, "LE"),
            KeySearchType.GreaterThan => CcsidConverter.GetBytes(37, "GT"),
            KeySearchType.GreaterThanOrEqual => CcsidConverter.GetBytes(37, "GE"),
            _ => throw new ArgumentOutOfRangeException(nameof(searchType)),
        };
}
