using System.Buffers;
using SharpSeries.HostServer;

namespace SharpSeries.Ifs;

/// <summary>
/// A <see cref="Stream"/> over a stream file in the IBM i integrated file system. Open
/// one with <see cref="IfsFileSystem.Open"/>, <see cref="IfsFileSystem.OpenRead"/>,
/// <see cref="IfsFileSystem.OpenWrite"/>, <see cref="IfsFileSystem.Create"/> or
/// <see cref="IfsFileSystem.Append"/> (or their async forms).
/// </summary>
/// <remarks>
/// Every read and write is a request to the server: the stream does not buffer. Read and
/// write in large blocks, or wrap the stream in a <see cref="BufferedStream"/> when the
/// caller works in small pieces (as <see cref="StreamReader"/> and <see cref="StreamWriter"/> do).
/// Offsets and sizes are 64-bit. Cancelling an operation part way through a reply leaves
/// the connection unusable; it is then disconnected instead of pooled.
/// </remarks>
public sealed class IfsFileStream : Stream
{
    private readonly IfsConnection _connection;
    private readonly IfsConnectionManager _session;
    private readonly int _handle;
    private readonly bool _canRead;
    private readonly bool _canWrite;
    private readonly long _appendStart;
    private long _position;
    private long _length;
    private bool _written;
    private bool _closed;

    internal IfsFileStream(IfsConnection connection, string path, IfsOpenResult open, bool canRead, bool canWrite, bool append)
    {
        _connection = connection;
        _session = connection.Session;
        _handle = open.Handle;
        _canRead = canRead;
        _canWrite = canWrite;
        _length = open.Size;
        Path = path;
        Ccsid = open.DataCcsid;
        if (append)
        {
            _position = _length;
            _appendStart = _length;
        }
        connection.FileOpened();
    }

    /// <summary>The path the stream was opened with.</summary>
    public string Path { get; }

    /// <summary>The CCSID the file's data is tagged with, as reported when the file was opened.</summary>
    public int Ccsid { get; }

    /// <inheritdoc/>
    public override bool CanRead => !_closed && _canRead;

    /// <inheritdoc/>
    public override bool CanWrite => !_closed && _canWrite;

    /// <inheritdoc/>
    public override bool CanSeek => !_closed;

    /// <summary>
    /// The length of the file: its size when it was opened, extended by writes and
    /// <see cref="SetLength"/> through this stream. Changes made by other jobs are not seen.
    /// </summary>
    public override long Length
    {
        get
        {
            ThrowIfClosed();
            return _length;
        }
    }

    /// <inheritdoc/>
    public override long Position
    {
        get
        {
            ThrowIfClosed();
            return _position;
        }
        set => Seek(value, SeekOrigin.Begin);
    }

    // The session the file was opened on. Once the connection is closed (or reopened on
    // another session) the handle means nothing to the server any more.
    private bool SessionIsCurrent => ReferenceEquals(_connection.CurrentSession, _session);

    private IfsConnectionManager Session => SessionIsCurrent
        ? _session
        : throw new InvalidOperationException("The connection this file stream was opened on has been closed.");

    private void ThrowIfClosed() => ObjectDisposedException.ThrowIf(_closed, this);

    private void ThrowIfCannotRead()
    {
        ThrowIfClosed();
        if (!_canRead) throw new NotSupportedException("The stream was not opened for reading.");
    }

    private void ThrowIfCannotWrite()
    {
        ThrowIfClosed();
        if (!_canWrite) throw new NotSupportedException("The stream was not opened for writing.");
    }

    /// <inheritdoc/>
    public override long Seek(long offset, SeekOrigin origin)
    {
        ThrowIfClosed();
        long target = origin switch
        {
            SeekOrigin.Begin => offset,
            SeekOrigin.Current => _position + offset,
            SeekOrigin.End => _length + offset,
            _ => throw new ArgumentOutOfRangeException(nameof(origin)),
        };
        if (target < 0) throw new IOException("An attempt was made to move the position before the beginning of the stream.");
        if (target < _appendStart) throw new IOException("A stream opened for appending cannot seek before the original end of the file.");
        _position = target;
        return _position;
    }

#if !NET
    private static void ValidateBufferArguments(byte[] buffer, int offset, int count)
    {
        ArgumentNullException.ThrowIfNull(buffer);
        if (offset < 0 || count < 0 || count > buffer.Length - offset)
            throw new ArgumentOutOfRangeException(offset < 0 ? nameof(offset) : nameof(count));
    }

#endif
    /// <inheritdoc/>
    public override int Read(byte[] buffer, int offset, int count)
    {
        ValidateBufferArguments(buffer, offset, count);
        return ReadAsync(buffer.AsMemory(offset, count), CancellationToken.None).AsTask().GetAwaiter().GetResult();
    }

    /// <inheritdoc/>
#if NET
    public override int Read(Span<byte> buffer)
#else
    public int Read(Span<byte> buffer)
#endif
    {
        byte[] rented = ArrayPool<byte>.Shared.Rent(buffer.Length);
        try
        {
            int n = ReadAsync(rented.AsMemory(0, buffer.Length), CancellationToken.None).AsTask().GetAwaiter().GetResult();
            rented.AsSpan(0, n).CopyTo(buffer);
            return n;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <inheritdoc/>
    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        ValidateBufferArguments(buffer, offset, count);
        return ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();
    }

    /// <summary>
    /// Reads up to <paramref name="buffer"/>.Length bytes from the current position.
    /// Returns 0 at the end of the file. A single read returns at most 16,000,000 bytes.
    /// </summary>
#if NET
    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
#else
    public async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
#endif
    {
        ThrowIfCannotRead();
        if (buffer.Length == 0) return 0;
        int n = await Session.ReadAsync(_handle, _position, buffer, Path, cancellationToken).ConfigureAwait(false);
        _position += n;
        if (_position > _length) _length = _position;
        return n;
    }

    /// <inheritdoc/>
    public override void Write(byte[] buffer, int offset, int count)
    {
        ValidateBufferArguments(buffer, offset, count);
        WriteAsync(buffer.AsMemory(offset, count), CancellationToken.None).AsTask().GetAwaiter().GetResult();
    }

    /// <inheritdoc/>
#if NET
    public override void Write(ReadOnlySpan<byte> buffer)
#else
    public void Write(ReadOnlySpan<byte> buffer)
#endif
        => WriteAsync(buffer.ToArray(), CancellationToken.None).AsTask().GetAwaiter().GetResult();

    /// <inheritdoc/>
    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        ValidateBufferArguments(buffer, offset, count);
        return WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();
    }

    /// <summary>Writes the bytes at the current position, in as many requests as the server's block size needs.</summary>
#if NET
    public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
#else
    public async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
#endif
    {
        ThrowIfCannotWrite();
        if (buffer.Length == 0) return;
        await Session.WriteAsync(_handle, _position, buffer, forceToStorage: false, Path, cancellationToken).ConfigureAwait(false);
        _position += buffer.Length;
        if (_position > _length) _length = _position;
        _written = true;
    }

    /// <summary>Asks the server to force the data written so far to storage.</summary>
    public override void Flush() => FlushAsync(CancellationToken.None).GetAwaiter().GetResult();

    /// <summary>Asks the server to force the data written so far to storage.</summary>
    public override async Task FlushAsync(CancellationToken cancellationToken)
    {
        ThrowIfClosed();
        if (!_written) return;
        await Session.CommitAsync(_handle, Path, cancellationToken).ConfigureAwait(false);
        _written = false;
    }

    /// <summary>Truncates or extends (with zeros) the file.</summary>
    public override void SetLength(long value) => SetLengthAsync(value).GetAwaiter().GetResult();

    /// <summary>Truncates or extends (with zeros) the file.</summary>
    public async Task SetLengthAsync(long value, CancellationToken cancellationToken = default)
    {
        ThrowIfCannotWrite();
        ArgumentOutOfRangeException.ThrowIfNegative(value);
        if (value < _appendStart) throw new IOException("A stream opened for appending cannot be truncated before the original end of the file.");
        await Session.SetSizeAsync(_handle, value, Path, cancellationToken).ConfigureAwait(false);
        _length = value;
    }

    /// <summary>Closes the file on the server.</summary>
    protected override void Dispose(bool disposing)
    {
        if (disposing && !_closed)
            CloseCoreAsync().GetAwaiter().GetResult();
        _closed = true;
        base.Dispose(disposing);
    }

    /// <summary>Closes the file on the server.</summary>
#if NET
    public override async ValueTask DisposeAsync()
#else
    public async ValueTask DisposeAsync()
#endif
    {
        if (!_closed)
            await CloseCoreAsync().ConfigureAwait(false);
        _closed = true;
#if NET
        await base.DisposeAsync().ConfigureAwait(false);
#else
        Dispose();
#endif
    }

    private async Task CloseCoreAsync()
    {
        _closed = true;
        // Nothing to close when the connection is gone or broken: the server ends the
        // job, and with it the open file, when the session is dropped.
        if (!SessionIsCurrent) return;
        try
        {
            if (!_session.IsBroken)
                await _session.CloseAsync(_handle, Path, CancellationToken.None).ConfigureAwait(false);
        }
        finally
        {
            _connection.FileClosed();
        }
    }
}
