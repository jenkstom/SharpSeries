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
public sealed record ConnectOptions(bool SystemNaming = false, string? DefaultSchema = null, string? DatabaseName = null)
{
    /// <summary>SQL naming, server default schema, system database.</summary>
    public static ConnectOptions Default { get; } = new();
}

/// <summary>
/// What the database host server reports about itself at connect.
/// </summary>
/// <param name="FunctionalLevel">The server's functional level, e.g. "V7R5M00014".</param>
/// <param name="RelationalDatabaseName">The relational database (RDB) name the session uses.</param>
/// <param name="JobIdentifier">The server job, as 26 characters: name, user and number.</param>
public sealed record ServerAttributes(string FunctionalLevel, string RelationalDatabaseName, string JobIdentifier)
{
    /// <summary>
    /// The release as "VxRyMz" (the first six characters of the functional level), or the
    /// whole functional level if it does not have that form.
    /// </summary>
    public string Release => FunctionalLevel.Length >= 6 && FunctionalLevel[0] == 'V' ? FunctionalLevel[..6] : FunctionalLevel;
}
