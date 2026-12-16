namespace SharpSeries.HostServer;

/// <summary>
/// Session settings a database connection sends when it signs on.
/// </summary>
/// <param name="SystemNaming">True for system naming (LIBRARY/FILE, unqualified names
/// resolved through the library list); false for SQL naming (SCHEMA.TABLE).</param>
/// <param name="DefaultSchema">Schema for unqualified names, or null for the server's
/// default (the user profile's name with SQL naming, the library list with system naming).</param>
/// <param name="DatabaseName">Relational database (RDB) to connect to, such as an
/// independent ASP's database; null for the system database.</param>
internal sealed record ConnectOptions(bool SystemNaming = false, string? DefaultSchema = null, string? DatabaseName = null)
{
    /// <summary>SQL naming, server default schema, system database.</summary>
    public static ConnectOptions Default { get; } = new();

    /// <summary>
    /// LOB values up to this many bytes arrive inline with their row; larger ones arrive as
    /// locators, read when the value is asked for. 0 to 15728640 (the default and maximum).
    /// </summary>
    public int LobThreshold { get; init; } = HostServerConnectionManager.MaxLobThreshold;

    /// <summary>The SQL package for extended dynamic support, or null for none.</summary>
    internal SqlPackage? Package { get; init; }

    /// <summary>With a package: also keep SELECT statements without parameter markers in it.</summary>
    public bool PackageCriteriaSelect { get; init; }

    /// <summary>
    /// Run the session under commitment control (*CS) from the start, so a read-only
    /// connection can roll back anything a function called by a query changed.
    /// </summary>
    public bool ReadOnly { get; init; }

    /// <summary>Whether communication with the server is encrypted with TLS; null for none.</summary>
    public TlsOptions? Tls { get; init; }

    /// <summary>The multi-factor authentication code sent at sign-on when the server asks; null for none.</summary>
    public string? AdditionalAuthenticationFactor { get; init; }

    /// <summary>Ask the server to RLE-compress its replies (JTOpen's "data compression").</summary>
    public bool DataCompression { get; init; } = true;

    /// <summary>Seconds of idleness before TCP keep-alive probes start; 0 leaves keep-alive off.</summary>
    public int KeepAliveSeconds { get; init; }

    /// <summary>Libraries added to the server job's library list at connect; null for none.</summary>
    public LibraryList? Libraries { get; init; }
}

/// <summary>How to secure a host server connection with TLS.</summary>
/// <param name="TrustServerCertificate">Accept any server certificate, for test systems with
/// self-signed certificates. Encrypts but does not authenticate the server.</param>
/// <param name="TargetHost">The name expected on the server certificate; null for the server name.</param>
internal sealed record TlsOptions(bool TrustServerCertificate = false, string? TargetHost = null);

/// <summary>
/// What the database host server reports about itself at connect.
/// </summary>
/// <param name="FunctionalLevel">The server's functional level, e.g. "V7R5M00014".</param>
/// <param name="RelationalDatabaseName">The relational database (RDB) name the session uses.</param>
/// <param name="JobIdentifier">The server job, as 26 characters: name, user and number.</param>
internal sealed record ServerAttributes(string FunctionalLevel, string RelationalDatabaseName, string JobIdentifier)
{
    /// <summary>
    /// The release as "VxRyMz" (the first six characters of the functional level), or the
    /// whole functional level if it does not have that form.
    /// </summary>
    public string Release => FunctionalLevel.Length >= 6 && FunctionalLevel[0] == 'V' ? FunctionalLevel[..6] : FunctionalLevel;
}
