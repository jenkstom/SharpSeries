namespace SharpSeries.DataQueues;

/// <summary>
/// The type of an IBM i data queue, as reported by the server.
/// </summary>
public enum DataQueueType
{
    /// <summary>First-in, first-out queue.</summary>
    Fifo = 0,

    /// <summary>Last-in, first-out queue.</summary>
    Lifo = 1,

    /// <summary>Keyed queue; entries are addressed by key.</summary>
    Keyed = 2,
}

/// <summary>
/// The key comparison operator used when reading from a keyed data queue.
/// Keys are compared as unsigned byte strings.
/// </summary>
public enum KeySearchType
{
    /// <summary>Match a key equal to the search key.</summary>
    Equal,

    /// <summary>Match a key not equal to the search key.</summary>
    NotEqual,

    /// <summary>Match a key less than the search key.</summary>
    LessThan,

    /// <summary>Match a key less than or equal to the search key.</summary>
    LessThanOrEqual,

    /// <summary>Match a key greater than the search key.</summary>
    GreaterThan,

    /// <summary>Match a key greater than or equal to the search key.</summary>
    GreaterThanOrEqual,
}

/// <summary>The public authority given to a data queue created by this client (CRTDTAQ AUT).</summary>
public enum DataQueueAuthority
{
    /// <summary>The library's create authority (*LIBCRTAUT), the default.</summary>
    LibraryCreateAuthority,

    /// <summary>*ALL.</summary>
    All,

    /// <summary>*CHANGE.</summary>
    Change,

    /// <summary>*EXCLUDE.</summary>
    Exclude,

    /// <summary>*USE.</summary>
    Use,
}

/// <summary>How a new data queue is created (the other parameters of CRTDTAQ).</summary>
public sealed record DataQueueCreateOptions
{
    /// <summary>The public authority (default *LIBCRTAUT).</summary>
    public DataQueueAuthority Authority { get; init; } = DataQueueAuthority.LibraryCreateAuthority;

    /// <summary>Whether entries carry sender information (SENDERID(*YES)); default false.</summary>
    public bool SaveSenderInformation { get; init; }

    /// <summary>For a non-keyed queue, first in first out (the default) or last in first out.</summary>
    public bool Lifo { get; init; }

    /// <summary>Whether entries are forced to auxiliary storage as they are written (FORCE(*YES)); default false.</summary>
    public bool ForceToAuxiliaryStorage { get; init; }

    /// <summary>The text description, up to 50 characters.</summary>
    public string Description { get; init; } = "";
}
