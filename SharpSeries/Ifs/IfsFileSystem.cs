using System.Runtime.CompilerServices;
using SharpSeries.Encoding;
using SharpSeries.HostServer;

namespace SharpSeries.Ifs;

/// <summary>
/// File and directory operations on the IBM i integrated file system (IFS) over an
/// <see cref="IfsConnection"/>: query, list, create, delete, rename, read and write.
/// </summary>
/// <remarks>
/// Paths are absolute IFS paths such as <c>/home/me/data.csv</c> or
/// <c>/QSYS.LIB/MYLIB.LIB</c>. Every method has an async form taking a
/// <see cref="CancellationToken"/> and a synchronous form. Failures reported by the
/// server raise <see cref="IfsException"/>.
/// </remarks>
public sealed class IfsFileSystem
{
    /// <summary>The CCSID new files are tagged with by the binary write methods: 65535, binary data.</summary>
    public const int BinaryCcsid = 65535;

    /// <summary>The CCSID text is written in by default: 1208, UTF-8.</summary>
    public const int Utf8Ccsid = 1208;

    private readonly IfsConnection _connection;

    /// <summary>Creates the file system view over an open (or to be opened) connection.</summary>
    public IfsFileSystem(IfsConnection connection)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
    }

    /// <summary>The connection the operations use.</summary>
    public IfsConnection Connection => _connection;

    /// <summary>Entries asked for per request when listing a directory (JTOpen uses 128).</summary>
    internal int ListPageSize { get; set; } = 128;

    private IfsConnectionManager Session => _connection.Session;

    private static string Normalize(string path, [CallerArgumentExpression(nameof(path))] string? name = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(path, name);
        if (path.Length > 1 && path.EndsWith('/')) path = path.TrimEnd('/');
        return path.Length == 0 ? "/" : path;
    }

    private static string Combine(string directory, string name) => directory.EndsWith('/') ? directory + name : directory + "/" + name;

    private static string NameOf(string path)
    {
        int slash = path.LastIndexOf('/');
        return slash < 0 ? path : path[(slash + 1)..];
    }

    private static IfsFileInfo ToInfo(IfsRawEntry e, string path, string name) => new(path, name)
    {
        IsDirectory = e.IsDirectory,
        IsFile = e.IsFile,
        IsSymbolicLink = e.IsSymbolicLink,
        IsReadOnly = (e.FixedAttributes & IfsExecutor.FixedAttributeReadOnly) != 0,
        IsHidden = (e.FixedAttributes & IfsExecutor.FixedAttributeHidden) != 0,
        Length = e.Size,
        Created = e.Created,
        Modified = e.Modified,
        Accessed = e.Accessed,
        ObjectType = e.ObjectType,
    };

    // ---------------------------------------------------------------------------------
    // Attributes
    // ---------------------------------------------------------------------------------

    /// <summary>Whether a file, directory or other object exists at the path.</summary>
    public async Task<bool> ExistsAsync(string path, CancellationToken cancellationToken = default)
        => await FindAsync(Normalize(path), cancellationToken).ConfigureAwait(false) != null;

    /// <inheritdoc cref="ExistsAsync"/>
    public bool Exists(string path) => ExistsAsync(path).GetAwaiter().GetResult();

    private async Task<IfsFileInfo?> FindAsync(string path, CancellationToken cancellationToken)
    {
        var entries = await Session.ListAttributesAsync(path, 0, null, false, cancellationToken).ConfigureAwait(false);
        if (entries == null || entries.Count == 0) return null;
        string name = NameOf(path);
        var match = entries.FirstOrDefault(e => Session.DecodeName(e.Name) == name) ?? entries[0];
        return ToInfo(match, path, name.Length == 0 ? "/" : name);
    }

    /// <summary>
    /// Gets the attributes of a file or directory. For a stream file the user can read,
    /// the data CCSID and owner are read too (two more requests).
    /// </summary>
    /// <exception cref="IfsException">The object does not exist (<see cref="IfsError.FileNotFound"/>) or cannot be read.</exception>
    public async Task<IfsFileInfo> GetInfoAsync(string path, CancellationToken cancellationToken = default)
    {
        path = Normalize(path);
        var info = await FindAsync(path, cancellationToken).ConfigureAwait(false)
            ?? throw IfsException.Create(2, path, "get attributes");
        if (info.IsFile)
        {
            // JTOpen getCCSID / getOwnerName: open for reading, list attributes of the open
            // instance with the OA1 and OA2 structures, close.
            IfsOpenResult open;
            try
            {
                open = await Session.OpenAsync(path, IfsExecutor.AccessRead, IfsExecutor.DenyNone, IfsExecutor.OpenFailOpen, 0, cancellationToken).ConfigureAwait(false);
            }
            catch (IfsException)
            {
                return info; // not readable (authority, lock): attributes without CCSID and owner
            }
            try
            {
                var (owner, ccsid) = await Session.GetOwnerAndCcsidAsync(open.Handle, path, cancellationToken).ConfigureAwait(false);
                info.Owner = owner;
                info.Ccsid = ccsid ?? open.DataCcsid;
            }
            finally
            {
                if (!Session.IsBroken)
                    await Session.CloseAsync(open.Handle, path, cancellationToken).ConfigureAwait(false);
            }
        }
        return info;
    }

    /// <inheritdoc cref="GetInfoAsync"/>
    public IfsFileInfo GetInfo(string path) => GetInfoAsync(path).GetAwaiter().GetResult();

    // ---------------------------------------------------------------------------------
    // Directories
    // ---------------------------------------------------------------------------------

    /// <summary>
    /// Lists the entries of a directory whose names match a pattern (<c>*</c> any run of
    /// characters, <c>?</c> one character). Large directories are read in pages, each
    /// continuing where the previous one stopped. "." and ".." are left out.
    /// </summary>
    /// <exception cref="IfsException">The directory does not exist (<see cref="IfsError.PathNotFound"/>).</exception>
    public async IAsyncEnumerable<IfsFileInfo> EnumerateDirectoryAsync(string path, string pattern = "*",
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        path = Normalize(path);
        ArgumentException.ThrowIfNullOrEmpty(pattern);
        if (pattern.Contains('/')) throw new ArgumentException("The pattern cannot contain '/'.", nameof(pattern));

        string listPath = Combine(path, pattern);
        bool hasWildcard = pattern.IndexOfAny(['*', '?']) >= 0;
        // "Restart by name" works only in QSYS.LIB and QDLS; elsewhere the server's
        // restart ID continues a listing (JTOpen IFSFileEnumeration).
        string upper = path.ToUpperInvariant();
        int qsys = upper.IndexOf("/QSYS.LIB", StringComparison.Ordinal);
        bool restartByName = upper.StartsWith("/QDLS", StringComparison.Ordinal) || (qsys >= 0 && qsys <= 11);

        byte[]? restart = null;
        bool restartIsName = false;
        bool first = true;
        string? lastName = null;
        while (true)
        {
            var page = await Session.ListAttributesAsync(listPath, ListPageSize, restart, restartIsName, cancellationToken).ConfigureAwait(false);
            if (first && (page == null || page.Count == 0))
            {
                // No match: tell an empty (or unmatched) directory from a missing one.
                var dir = await FindAsync(path, cancellationToken).ConfigureAwait(false);
                if (dir == null) throw IfsException.Create(3, path, "list");
                if (!dir.IsDirectory) throw IfsException.Create(16, path, "list (not a directory)");
                yield break;
            }
            first = false;
            if (page == null || page.Count == 0) yield break;

            foreach (var e in page)
            {
                string name = Session.DecodeName(e.Name);
                if (name is "." or ".." || name == lastName) continue;
                yield return ToInfo(e, Combine(path, name), name);
            }

            if (!hasWildcard) yield break;
            var last = page[^1];
            lastName = Session.DecodeName(last.Name);
            if (restartByName || last.RestartId.All(b => b == 0))
            {
                restart = last.Name;
                restartIsName = true;
            }
            else
            {
                restart = last.RestartId;
                restartIsName = false;
            }
        }
    }

    /// <summary>Lists a directory (see <see cref="EnumerateDirectoryAsync"/>).</summary>
    public async Task<IReadOnlyList<IfsFileInfo>> ListDirectoryAsync(string path, string pattern = "*", CancellationToken cancellationToken = default)
    {
        var list = new List<IfsFileInfo>();
        await foreach (var info in EnumerateDirectoryAsync(path, pattern, cancellationToken).ConfigureAwait(false))
            list.Add(info);
        return list;
    }

    /// <inheritdoc cref="ListDirectoryAsync"/>
    public IReadOnlyList<IfsFileInfo> ListDirectory(string path, string pattern = "*")
        => ListDirectoryAsync(path, pattern).GetAwaiter().GetResult();

    /// <summary>Creates a directory. Its parent must exist.</summary>
    /// <exception cref="IfsException"><see cref="IfsError.AlreadyExists"/> or <see cref="IfsError.PathNotFound"/>.</exception>
    public Task CreateDirectoryAsync(string path, CancellationToken cancellationToken = default)
        => Session.CreateDirectoryAsync(Normalize(path), cancellationToken);

    /// <inheritdoc cref="CreateDirectoryAsync"/>
    public void CreateDirectory(string path) => CreateDirectoryAsync(path).GetAwaiter().GetResult();

    /// <summary>
    /// Deletes a directory. Without <paramref name="recursive"/> it must be empty; with
    /// it, its contents are deleted first (symbolic links are removed, not followed).
    /// </summary>
    public async Task DeleteDirectoryAsync(string path, bool recursive = false, CancellationToken cancellationToken = default)
    {
        path = Normalize(path);
        if (recursive)
        {
            var entries = await ListDirectoryAsync(path, "*", cancellationToken).ConfigureAwait(false);
            foreach (var e in entries)
            {
                if (e.IsDirectory && !e.IsSymbolicLink)
                    await DeleteDirectoryAsync(e.Path, true, cancellationToken).ConfigureAwait(false);
                else
                    await Session.DeleteFileAsync(e.Path, cancellationToken).ConfigureAwait(false);
            }
        }
        await Session.DeleteDirectoryAsync(path, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc cref="DeleteDirectoryAsync"/>
    public void DeleteDirectory(string path, bool recursive = false) => DeleteDirectoryAsync(path, recursive).GetAwaiter().GetResult();

    // ---------------------------------------------------------------------------------
    // Files
    // ---------------------------------------------------------------------------------

    /// <summary>Deletes a file (or symbolic link).</summary>
    /// <exception cref="IfsException"><see cref="IfsError.FileNotFound"/>, <see cref="IfsError.FileInUse"/>, ...</exception>
    public Task DeleteFileAsync(string path, CancellationToken cancellationToken = default)
        => Session.DeleteFileAsync(Normalize(path), cancellationToken);

    /// <inheritdoc cref="DeleteFileAsync"/>
    public void DeleteFile(string path) => DeleteFileAsync(path).GetAwaiter().GetResult();

    /// <summary>
    /// Renames or moves a file or directory. With <paramref name="replace"/> an existing
    /// target file is replaced; otherwise it fails with <see cref="IfsError.AlreadyExists"/>.
    /// </summary>
    public Task RenameAsync(string source, string target, bool replace = false, CancellationToken cancellationToken = default)
        => Session.RenameAsync(Normalize(source), Normalize(target), replace, cancellationToken);

    /// <inheritdoc cref="RenameAsync"/>
    public void Rename(string source, string target, bool replace = false) => RenameAsync(source, target, replace).GetAwaiter().GetResult();

    /// <summary>
    /// Opens a file as a stream.
    /// </summary>
    /// <param name="path">The file path.</param>
    /// <param name="mode">
    /// What to do when the file does or does not exist, as for <see cref="FileStream"/>:
    /// CreateNew, Create (replace), Open, OpenOrCreate, Truncate, or Append (open or
    /// create, then write at the end; needs <see cref="FileAccess.Write"/>).
    /// </param>
    /// <param name="access">Read, Write or ReadWrite.</param>
    /// <param name="share">
    /// What other opens of the file may do meanwhile: None, Read, Write or ReadWrite.
    /// </param>
    /// <param name="ccsid">The CCSID to tag the file's data with if the open creates it.</param>
    /// <param name="cancellationToken">Cancels the request.</param>
    public async Task<IfsFileStream> OpenAsync(string path, FileMode mode, FileAccess access = FileAccess.ReadWrite,
        FileShare share = FileShare.Read, int ccsid = BinaryCcsid, CancellationToken cancellationToken = default)
    {
        path = Normalize(path);
        if (mode == FileMode.Append && access != FileAccess.Write)
            throw new ArgumentException("Append mode can only be used with FileAccess.Write.", nameof(access));
        if (ccsid is < 0 or > 65535) throw new ArgumentOutOfRangeException(nameof(ccsid));

        int option = mode switch
        {
            FileMode.CreateNew => IfsExecutor.OpenCreateFail,
            FileMode.Create => IfsExecutor.OpenCreateReplace,
            FileMode.Open => IfsExecutor.OpenFailOpen,
            FileMode.OpenOrCreate or FileMode.Append => IfsExecutor.OpenCreateOpen,
            FileMode.Truncate => IfsExecutor.OpenFailReplace,
            _ => throw new ArgumentOutOfRangeException(nameof(mode)),
        };
        if ((option & (IfsExecutor.OpenCreateReplace | IfsExecutor.OpenFailReplace)) != 0 && (access & FileAccess.Write) == 0)
            throw new ArgumentException($"FileMode.{mode} needs write access.", nameof(access));

        int accessIntent = (access.HasFlag(FileAccess.Read) ? IfsExecutor.AccessRead : 0)
                         | (access.HasFlag(FileAccess.Write) ? IfsExecutor.AccessWrite : 0);
        int sharing = (share.HasFlag(FileShare.Read) ? 0 : IfsExecutor.DenyReaders)
                    | (share.HasFlag(FileShare.Write) ? 0 : IfsExecutor.DenyWriters);

        var open = await Session.OpenAsync(path, accessIntent, sharing, option, ccsid, cancellationToken).ConfigureAwait(false);
        return new IfsFileStream(_connection, path, open, access.HasFlag(FileAccess.Read), access.HasFlag(FileAccess.Write), mode == FileMode.Append);
    }

    /// <inheritdoc cref="OpenAsync"/>
    public IfsFileStream Open(string path, FileMode mode, FileAccess access = FileAccess.ReadWrite, FileShare share = FileShare.Read, int ccsid = BinaryCcsid)
        => OpenAsync(path, mode, access, share, ccsid).GetAwaiter().GetResult();

    /// <summary>Opens an existing file for reading; others may read it meanwhile.</summary>
    public Task<IfsFileStream> OpenReadAsync(string path, CancellationToken cancellationToken = default)
        => OpenAsync(path, FileMode.Open, FileAccess.Read, FileShare.Read, BinaryCcsid, cancellationToken);

    /// <inheritdoc cref="OpenReadAsync"/>
    public IfsFileStream OpenRead(string path) => OpenReadAsync(path).GetAwaiter().GetResult();

    /// <summary>Opens a file for writing at its start, creating it (tagged with <paramref name="ccsid"/>) if missing.</summary>
    public Task<IfsFileStream> OpenWriteAsync(string path, int ccsid = BinaryCcsid, CancellationToken cancellationToken = default)
        => OpenAsync(path, FileMode.OpenOrCreate, FileAccess.Write, FileShare.Read, ccsid, cancellationToken);

    /// <inheritdoc cref="OpenWriteAsync"/>
    public IfsFileStream OpenWrite(string path, int ccsid = BinaryCcsid) => OpenWriteAsync(path, ccsid).GetAwaiter().GetResult();

    /// <summary>Creates a file, or empties an existing one, and opens it for reading and writing.</summary>
    public Task<IfsFileStream> CreateAsync(string path, int ccsid = BinaryCcsid, CancellationToken cancellationToken = default)
        => OpenAsync(path, FileMode.Create, FileAccess.ReadWrite, FileShare.Read, ccsid, cancellationToken);

    /// <inheritdoc cref="CreateAsync"/>
    public IfsFileStream Create(string path, int ccsid = BinaryCcsid) => CreateAsync(path, ccsid).GetAwaiter().GetResult();

    /// <summary>Opens a file for writing at its end, creating it (tagged with <paramref name="ccsid"/>) if missing.</summary>
    public Task<IfsFileStream> AppendAsync(string path, int ccsid = BinaryCcsid, CancellationToken cancellationToken = default)
        => OpenAsync(path, FileMode.Append, FileAccess.Write, FileShare.Read, ccsid, cancellationToken);

    /// <inheritdoc cref="AppendAsync"/>
    public IfsFileStream Append(string path, int ccsid = BinaryCcsid) => AppendAsync(path, ccsid).GetAwaiter().GetResult();

    /// <summary>Reads a whole file.</summary>
    public async Task<byte[]> ReadAllBytesAsync(string path, CancellationToken cancellationToken = default)
    {
        await using var stream = await OpenReadAsync(path, cancellationToken).ConfigureAwait(false);
        return await ReadToEndAsync(stream, cancellationToken).ConfigureAwait(false);
    }

    private static async Task<byte[]> ReadToEndAsync(IfsFileStream stream, CancellationToken cancellationToken)
    {
        if (stream.Length > Array.MaxLength) throw new IOException($"'{stream.Path}' is too large to read into one array.");
        // The size at open is a hint: the file may grow or shrink while it is read.
        var buffer = new byte[Math.Max(stream.Length, 0)];
        int total = 0;
        while (true)
        {
            if (total == buffer.Length)
            {
                if (buffer.Length == Array.MaxLength) throw new IOException($"'{stream.Path}' is too large to read into one array.");
                Array.Resize(ref buffer, (int)Math.Min(Array.MaxLength, Math.Max(4096L, buffer.Length * 2L)));
            }
            int n = await stream.ReadAsync(buffer.AsMemory(total), cancellationToken).ConfigureAwait(false);
            if (n == 0) break;
            total += n;
        }
        if (total != buffer.Length) Array.Resize(ref buffer, total);
        return buffer;
    }

    /// <inheritdoc cref="ReadAllBytesAsync"/>
    public byte[] ReadAllBytes(string path) => ReadAllBytesAsync(path).GetAwaiter().GetResult();

    /// <summary>
    /// Writes a whole file, creating it or replacing its contents. A new file is tagged
    /// with <paramref name="ccsid"/> (binary, 65535, by default); an existing one keeps its tag.
    /// </summary>
    public async Task WriteAllBytesAsync(string path, ReadOnlyMemory<byte> bytes, int ccsid = BinaryCcsid, CancellationToken cancellationToken = default)
    {
        await using var stream = await OpenAsync(path, FileMode.Create, FileAccess.Write, FileShare.Read, ccsid, cancellationToken).ConfigureAwait(false);
        await stream.WriteAsync(bytes, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc cref="WriteAllBytesAsync(string, ReadOnlyMemory{byte}, int, CancellationToken)"/>
    public Task WriteAllBytesAsync(string path, byte[] bytes, int ccsid = BinaryCcsid, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(bytes);
        return WriteAllBytesAsync(path, bytes.AsMemory(), ccsid, cancellationToken);
    }

    /// <inheritdoc cref="WriteAllBytesAsync(string, ReadOnlyMemory{byte}, int, CancellationToken)"/>
    public void WriteAllBytes(string path, byte[] bytes, int ccsid = BinaryCcsid) => WriteAllBytesAsync(path, bytes, ccsid).GetAwaiter().GetResult();

    /// <summary>
    /// Reads a whole file as text. Without <paramref name="ccsid"/> the file's own CCSID
    /// tag decides the encoding (UTF-8 when it is tagged binary, 65535).
    /// </summary>
    public async Task<string> ReadAllTextAsync(string path, int? ccsid = null, CancellationToken cancellationToken = default)
    {
        await using var stream = await OpenReadAsync(path, cancellationToken).ConfigureAwait(false);
        var bytes = await ReadToEndAsync(stream, cancellationToken).ConfigureAwait(false);
        int use = ccsid ?? (stream.Ccsid is 0 or BinaryCcsid ? Utf8Ccsid : stream.Ccsid);
        return CcsidConverter.GetString(use, bytes);
    }

    /// <inheritdoc cref="ReadAllTextAsync"/>
    public string ReadAllText(string path, int? ccsid = null) => ReadAllTextAsync(path, ccsid).GetAwaiter().GetResult();

    /// <summary>
    /// Writes a whole file as text encoded in <paramref name="ccsid"/> (UTF-8, 1208, by
    /// default), creating it or replacing its contents. A new file is tagged with that
    /// CCSID; an existing file keeps its tag.
    /// </summary>
    public Task WriteAllTextAsync(string path, string text, int ccsid = Utf8Ccsid, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(text);
        return WriteAllBytesAsync(path, CcsidConverter.GetBytes(ccsid, text), ccsid, cancellationToken);
    }

    /// <inheritdoc cref="WriteAllTextAsync"/>
    public void WriteAllText(string path, string text, int ccsid = Utf8Ccsid) => WriteAllTextAsync(path, text, ccsid).GetAwaiter().GetResult();
}
