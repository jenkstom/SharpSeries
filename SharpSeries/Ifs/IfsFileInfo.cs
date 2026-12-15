namespace SharpSeries.Ifs;

/// <summary>
/// Attributes of a file, directory or other object in the integrated file system.
/// </summary>
public sealed class IfsFileInfo
{
    internal IfsFileInfo(string path, string name)
    {
        Path = path;
        Name = name;
    }

    /// <summary>The full path, e.g. /home/me/report.txt.</summary>
    public string Path { get; }

    /// <summary>The last part of the path, e.g. report.txt.</summary>
    public string Name { get; }

    /// <summary>Whether the object is a directory (a symbolic link to one counts).</summary>
    public bool IsDirectory { get; internal init; }

    /// <summary>Whether the object is a stream file (a symbolic link to one counts).</summary>
    public bool IsFile { get; internal init; }

    /// <summary>Whether the object is a symbolic link.</summary>
    public bool IsSymbolicLink { get; internal init; }

    /// <summary>Whether the read-only attribute is set.</summary>
    public bool IsReadOnly { get; internal init; }

    /// <summary>Whether the hidden attribute is set.</summary>
    public bool IsHidden { get; internal init; }

    /// <summary>The size in bytes.</summary>
    public long Length { get; internal init; }

    /// <summary>When the object was created (UTC).</summary>
    public DateTimeOffset Created { get; internal init; }

    /// <summary>When the object's data was last changed (UTC).</summary>
    public DateTimeOffset Modified { get; internal init; }

    /// <summary>When the object was last accessed (UTC).</summary>
    public DateTimeOffset Accessed { get; internal init; }

    /// <summary>
    /// The server's object type: 1 stream file, 2 directory, 3 symbolic link,
    /// 4 IBM i object (in QSYS.LIB), 5 FIFO, 6 character device, 7 block device, 8 socket.
    /// </summary>
    public int ObjectType { get; internal init; }

    /// <summary>
    /// The CCSID the file's data is tagged with (for example 1208 for UTF-8, 819 for
    /// ASCII, 65535 for binary). Set by <see cref="IfsFileSystem.GetInfoAsync"/> for
    /// stream files the user can read; null otherwise and in directory listings.
    /// </summary>
    public int? Ccsid { get; internal set; }

    /// <summary>
    /// The user profile that owns the file. Set by <see cref="IfsFileSystem.GetInfoAsync"/>
    /// for stream files the user can read; null otherwise and in directory listings.
    /// </summary>
    public string? Owner { get; internal set; }

    /// <inheritdoc/>
    public override string ToString() => Path;
}
