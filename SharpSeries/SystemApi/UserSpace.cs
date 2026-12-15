using SharpSeries.Commands;

namespace SharpSeries.SystemApi;

/// <summary>
/// A user space (*USRSPC): a named, byte-addressable object of up to 16 MB, created,
/// read, changed and deleted with the QUSCRTUS, QUSRTVUS, QUSCHGUS and QUSDLTUS APIs.
/// </summary>
/// <remarks>Offsets are 0-based here (the APIs count from 1).</remarks>
public sealed class UserSpace
{
    private readonly CommandConnection _connection;

    /// <summary>Refers to user space <paramref name="library"/>/<paramref name="name"/>; nothing is created yet.</summary>
    public UserSpace(CommandConnection connection, string library, string name)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        ArgumentException.ThrowIfNullOrWhiteSpace(library);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        Library = library.Trim().ToUpperInvariant();
        Name = name.Trim().ToUpperInvariant();
    }

    /// <summary>The library.</summary>
    public string Library { get; }

    /// <summary>The user space name.</summary>
    public string Name { get; }

    private ProgramParameter QualifiedName(int ccsid) => ProgramParameter.Input(HostData.QualifiedName(Name, Library, ccsid));

    /// <summary>
    /// Creates the user space (QUSCRTUS) of <paramref name="size"/> bytes, every byte set to
    /// <paramref name="initialValue"/>.
    /// </summary>
    /// <param name="size">The initial size in bytes (1 to 16,776,704).</param>
    /// <param name="initialValue">The value of every byte.</param>
    /// <param name="replace">Replace an existing user space of the same name; otherwise that is an error (CPF9870).</param>
    /// <param name="text">The object description.</param>
    /// <param name="extendedAttribute">A free-form attribute of up to 10 characters.</param>
    /// <param name="publicAuthority">*ALL, *CHANGE, *EXCLUDE, *LIBCRTAUT (the default) or *USE.</param>
    /// <param name="cancellationToken">Cancels the request.</param>
    public async Task CreateAsync(int size, byte initialValue = 0, bool replace = false, string text = "", string extendedAttribute = "",
        string publicAuthority = "*LIBCRTAUT", CancellationToken cancellationToken = default)
    {
        if (size < 1) throw new ArgumentOutOfRangeException(nameof(size), "The size must be at least 1 byte.");
        int ccsid = await ApiCall.JobCcsidAsync(_connection, cancellationToken).ConfigureAwait(false);
        await ApiCall.CallAsync(_connection, "QUSCRTUS",
        [
            QualifiedName(ccsid),
            ProgramParameter.Input(HostData.Text(extendedAttribute ?? "", 10, ccsid)),
            ProgramParameter.Input(HostData.Int32(size)),
            ProgramParameter.Input([initialValue]),
            ProgramParameter.Input(HostData.Text(publicAuthority.ToUpperInvariant(), 10, ccsid)),
            ProgramParameter.Input(HostData.Text(text ?? "", 50, ccsid)),
            ProgramParameter.Input(HostData.Text(replace ? "*YES" : "*NO", 10, ccsid)),
            ApiCall.ErrorCode(),
        ], cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Reads <paramref name="length"/> bytes from <paramref name="offset"/> (QUSRTVUS).</summary>
    public async Task<byte[]> ReadAsync(int offset, int length, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(length);
        int ccsid = await ApiCall.JobCcsidAsync(_connection, cancellationToken).ConfigureAwait(false);
        var result = await ApiCall.CallAsync(_connection, "QUSRTVUS",
        [
            QualifiedName(ccsid),
            ProgramParameter.Input(HostData.Int32(offset + 1)),
            ProgramParameter.Input(HostData.Int32(length)),
            ProgramParameter.Output(length),
            ApiCall.ErrorCode(),
        ], cancellationToken).ConfigureAwait(false);
        return result.GetOutput(3);
    }

    /// <summary>Reads text of <paramref name="length"/> bytes in the server job's CCSID, trailing blanks removed.</summary>
    public async Task<string> ReadTextAsync(int offset, int length, CancellationToken cancellationToken = default)
        => HostData.ReadText(await ReadAsync(offset, length, cancellationToken).ConfigureAwait(false), _connection.JobCcsid);

    /// <summary>
    /// Writes <paramref name="data"/> at <paramref name="offset"/> (QUSCHGUS).
    /// <paramref name="force"/> forces the change to auxiliary storage before returning.
    /// </summary>
    public async Task WriteAsync(int offset, byte[] data, bool force = false, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        ArgumentNullException.ThrowIfNull(data);
        if (data.Length == 0) throw new ArgumentException("There is nothing to write.", nameof(data));
        int ccsid = await ApiCall.JobCcsidAsync(_connection, cancellationToken).ConfigureAwait(false);
        await ApiCall.CallAsync(_connection, "QUSCHGUS",
        [
            QualifiedName(ccsid),
            ProgramParameter.Input(HostData.Int32(offset + 1)),
            ProgramParameter.Input(HostData.Int32(data.Length)),
            ProgramParameter.Input(data),
            ProgramParameter.Input(HostData.Text(force ? "1" : "0", 1, ccsid)),
            ApiCall.ErrorCode(),
        ], cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Writes text in the server job's CCSID at <paramref name="offset"/>.</summary>
    public async Task WriteTextAsync(int offset, string text, bool force = false, CancellationToken cancellationToken = default)
    {
        int ccsid = await ApiCall.JobCcsidAsync(_connection, cancellationToken).ConfigureAwait(false);
        await WriteAsync(offset, HostData.Text(text, ccsid: ccsid), force, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Deletes the user space (QUSDLTUS).</summary>
    public async Task DeleteAsync(CancellationToken cancellationToken = default)
    {
        int ccsid = await ApiCall.JobCcsidAsync(_connection, cancellationToken).ConfigureAwait(false);
        await ApiCall.CallAsync(_connection, "QUSDLTUS", [QualifiedName(ccsid), ApiCall.ErrorCode()], cancellationToken).ConfigureAwait(false);
    }
}
