using SharpSeries.HostServer;

namespace SharpSeries.Printing;

/// <summary>
/// Read-only, forward-only stream over an open spooled file. Each read asks the server
/// for the next block; disposing closes the server's handle.
/// </summary>
internal sealed class SpooledFileReadStream : Stream
{
    private const int BlockSize = 32 * 1024;

    private readonly NetworkPrintConnectionManager _session;
    private readonly int _lease;
    private readonly byte[] _handle;
    private byte[] _buffer = Array.Empty<byte>();
    private int _pos;
    private bool _eof;
    private bool _closed;
    private long _position;

    public SpooledFileReadStream(NetworkPrintConnectionManager session, byte[] handle)
    {
        _session = session;
        _lease = session.LeaseGeneration;
        _handle = handle;
    }

    public override bool CanRead => !_closed;
    public override bool CanSeek => false;
    public override bool CanWrite => false;
    public override long Length => throw new NotSupportedException();
    public override long Position { get => _position; set => throw new NotSupportedException(); }

    public override int Read(byte[] buffer, int offset, int count)
        => ReadAsync(buffer.AsMemory(offset, count)).AsTask().GetAwaiter().GetResult();

#if NET
    public override async ValueTask<int> ReadAsync(Memory<byte> destination, CancellationToken cancellationToken = default)
#else
    public async ValueTask<int> ReadAsync(Memory<byte> destination, CancellationToken cancellationToken = default)
#endif
    {
        ObjectDisposedException.ThrowIf(_closed, this);
        if (destination.Length == 0) return 0;
        while (_pos >= _buffer.Length)
        {
            if (_eof) return 0;
            if (_session.LeaseGeneration != _lease)
                throw new InvalidOperationException("The spooled file's connection was closed.");
            _buffer = await _session.ReadAsync(_handle, BlockSize, cancellationToken).ConfigureAwait(false);
            _pos = 0;
            if (_buffer.Length == 0) _eof = true;
        }
        int n = Math.Min(destination.Length, _buffer.Length - _pos);
        _buffer.AsMemory(_pos, n).CopyTo(destination);
        _pos += n;
        _position += n;
        return n;
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        => ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

#if NET
    public override async ValueTask DisposeAsync()
#else
    public async ValueTask DisposeAsync()
#endif
    {
        if (!_closed)
        {
            _closed = true;
            if (_session.LeaseGeneration == _lease && !_session.IsBroken)
                await _session.CloseAsync(_handle, CancellationToken.None).ConfigureAwait(false);
        }
#if NET
        await base.DisposeAsync().ConfigureAwait(false);
#else
        Dispose();
#endif
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing && !_closed)
        {
            _closed = true;
            if (_session.LeaseGeneration == _lease && !_session.IsBroken)
                _session.CloseAsync(_handle, CancellationToken.None).GetAwaiter().GetResult();
        }
        base.Dispose(disposing);
    }

    public override void Flush() { }
    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value) => throw new NotSupportedException();
    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
}
