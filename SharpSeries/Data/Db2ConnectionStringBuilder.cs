using System.Data.Common;

namespace SharpSeries.Data;

/// <summary>
/// Provides a simple way to create and manage the contents of connection strings 
/// used by the <see cref="Db2Connection"/> class.
/// Inherits from ADO.NET's base builder to support dictionary-style parsing and configuration of parameters.
/// </summary>
public class Db2ConnectionStringBuilder : DbConnectionStringBuilder
{
    /// <summary>
    /// Initializes a new, empty connection string builder.
    /// </summary>
    public Db2ConnectionStringBuilder() { }
    
    /// <summary>
    /// Initializes a new connection string builder parsed from an existing connection string.
    /// </summary>
    /// <param name="connectionString">The connection string to parse.</param>
    public Db2ConnectionStringBuilder(string connectionString) 
    { 
        ConnectionString = connectionString; 
    }

    /// <summary>
    /// Gets or sets the IP address or host name of the IBM i system.
    /// </summary>
    public string Server 
    { 
        // Retrieves the value from the dictionary, falling back to an empty string.
        get => TryGetValue("Server", out var v) ? v?.ToString() ?? "" : ""; 
        set => this["Server"] = value; 
    }

    /// <summary>
    /// The host server port to connect to directly: the database server (as-database,
    /// usually 8471) for <c>Db2Connection</c>, the data queue server for
    /// <c>DataQueueConnection</c>. 0 (the default) asks the IBM i Server Mapper on port 449.
    /// </summary>
    public int Port 
    { 
        get => TryGetValue("Port", out var v) && int.TryParse(v?.ToString(), out var p) && p > 0 ? p : 0; 
        set => this["Port"] = value; 
    }

    /// <summary>
    /// The relational database (RDB) to connect to, at most 18 characters: the name of an
    /// independent ASP's database, or empty (the default) for the system database. The
    /// server refuses names it does not know.
    /// </summary>
    public string Database 
    { 
        get => TryGetValue("Database", out var v) ? v?.ToString() ?? "" : ""; 
        set => this["Database"] = value; 
    }

    /// <summary>
    /// Gets or sets the User ID utilized for the Host Server authentication handshake.
    /// Must be an active user profile on the IBM i. Length must not exceed 10 characters.
    /// </summary>
    public string UserID 
    { 
        get => TryGetValue("User ID", out var v) ? v?.ToString() ?? "" : ""; 
        set => this["User ID"] = value; 
    }

    /// <summary>
    /// Gets or sets the password or pass-phrase for the User ID.
    /// </summary>
    public string Password 
    { 
        get => TryGetValue("Password", out var v) ? v?.ToString() ?? "" : ""; 
        set => this["Password"] = value; 
    }

    /// <summary>
    /// The current multi-factor authentication code (TOTP), for a server where MFA is on
    /// (IBM i 7.6): sent at sign-on when the server asks for one. Each new server session
    /// signs on again, so a code that has since expired makes later sign-ons fail; keep
    /// one connection open, or supply a fresh code. Key: <c>Additional Authentication Factor</c>.
    /// </summary>
    public string AdditionalAuthenticationFactor
    {
        get => TryGetValue("Additional Authentication Factor", out var v) ? v?.ToString() ?? "" : "";
        set => this["Additional Authentication Factor"] = value;
    }

    /// <summary>
    /// The naming convention: "SQL" (the default; SCHEMA.TABLE) or "System" (LIBRARY/FILE,
    /// with unqualified names resolved through the job's library list).
    /// </summary>
    public string Naming 
    { 
        get => TryGetValue("Naming", out var v) ? v?.ToString() ?? "SQL" : "SQL"; 
        set => this["Naming"] = value; 
    }

    /// <summary>
    /// The schema (library) for unqualified names. Empty (the default) leaves the server's
    /// default: the user profile's name with SQL naming, the library list with system
    /// naming. Upper-cased unless written in double quotes, which the connection string
    /// needs wrapped in single quotes: <c>Default Schema=MyLib</c>.
    /// </summary>
    public string DefaultSchema
    {
        get => TryGetValue("Default Schema", out var v) ? v?.ToString() ?? "" : "";
        set => this["Default Schema"] = value;
    }

    /// <summary>
    /// Libraries for the server job's library list, separated by commas or spaces, as
    /// JTOpen's "libraries" property: <c>Libraries=APPLIB,UTILLIB</c> replaces the user
    /// part of the library list; with <c>*LIBL</c> in the list, the libraries before it
    /// are added to the front of the job's list and the ones after it to the end
    /// (<c>Libraries=APPLIB,*LIBL,UTILLIB</c>). With SQL naming and no Default Schema,
    /// the first library also becomes the default schema; a Default Schema not in the
    /// list is added at its front. A library that does not exist or is already in the
    /// list is skipped without an error.
    /// </summary>
    public string Libraries
    {
        get => TryGetValue("Libraries", out var v) ? v?.ToString() ?? "" : "";
        set => this["Libraries"] = value;
    }

    /// <summary>The session settings these keys ask for; throws for an unknown Naming value.</summary>
    internal SharpSeries.HostServer.ConnectOptions ConnectOptions
    {
        get
        {
            bool system = Naming.Trim().ToUpperInvariant() switch
            {
                "SQL" or "" => false,
                "SYSTEM" => true,
                _ => throw new ArgumentException($"Naming must be SQL or System, not '{Naming}'."),
            };
            string schema = DefaultSchema.Trim();
            schema = schema.Length >= 2 && schema[0] == '"' && schema[^1] == '"'
                ? schema[1..^1].Replace("\"\"", "\"")
                : schema.ToUpperInvariant();
            string database = Database.Trim();
            var libraries = SharpSeries.HostServer.LibraryList.Parse(Libraries, schema.Length > 0 ? schema : null);
            // JTOpen: with SQL naming, the first library listed is the default schema.
            if (schema.Length == 0 && !system && libraries?.First is { } first && !Libraries.TrimStart().StartsWith(','))
                schema = first.Length >= 2 && first[0] == '"' ? first[1..^1] : first;
            return new(system, schema.Length > 0 ? schema : null, database.Length > 0 ? database : null)
            {
                Libraries = libraries,
                LobThreshold = LobThreshold,
                ReadOnly = ReadOnly,
                Tls = TlsOptions,
                AdditionalAuthenticationFactor = AdditionalAuthenticationFactor.Length > 0 ? AdditionalAuthenticationFactor : null,
                KeepAliveSeconds = KeepAlive,
                DataCompression = DataCompression,
                Package = SqlPackage,
                PackageCriteriaSelect = string.Equals(PackageCriteria.Trim(), "select", StringComparison.OrdinalIgnoreCase),
            };
        }
    }

    private bool Flag(string key, bool defaultValue, params string[] aliases)
    {
        foreach (var name in aliases.Prepend(key))
        {
            if (!TryGetValue(name, out var v) || v == null) continue;
            string text = v.ToString()!.Trim();
            if (bool.TryParse(text, out var b)) return b;
            return text.ToLowerInvariant() switch
            {
                "yes" or "1" or "on" or "required" or "mandatory" => true,
                "no" or "0" or "off" or "optional" => false,
                _ => throw new ArgumentException($"{name} must be true or false, not '{text}'."),
            };
        }
        return defaultValue;
    }

    /// <summary>
    /// Whether to encrypt the connection with TLS (default false). The host servers'
    /// secure ports are used: the Server Mapper names them ("as-database-s", "as-dtaq-s"),
    /// normally 9471 and 9472. Also accepted as "SSL" or "Secure".
    /// </summary>
    public bool Encrypt
    {
        get => Flag("Encrypt", false, "SSL", "Secure");
        set => this["Encrypt"] = value;
    }

    /// <summary>
    /// With <see cref="Encrypt"/>, accept the server's certificate without checking it
    /// (default false). Only for test systems with self-signed certificates: the
    /// connection is encrypted but the server is not authenticated.
    /// </summary>
    public bool TrustServerCertificate
    {
        get => Flag("TrustServerCertificate", false, "Trust Server Certificate");
        set => this["TrustServerCertificate"] = value;
    }

    internal SharpSeries.HostServer.TlsOptions? TlsOptions => Encrypt ? new(TrustServerCertificate) : null;

    /// <summary>
    /// LOB values (BLOB, CLOB, DBCLOB, XML) up to this many bytes are sent inline with
    /// their row; larger ones are read through a locator when the value is asked for.
    /// 0 to 15728640, the default and the server's maximum, as in JTOpen ("lob threshold").
    /// </summary>
    public int LobThreshold
    {
        get => TryGetValue("LOB Threshold", out var v) && int.TryParse(v?.ToString(), out var n)
            ? Math.Clamp(n, 0, SharpSeries.HostServer.HostServerConnectionManager.MaxLobThreshold)
            : SharpSeries.HostServer.HostServerConnectionManager.MaxLobThreshold;
        set => this["LOB Threshold"] = value;
    }

    /// <summary>
    /// Extended dynamic support (default false): statements are prepared into an SQL
    /// package (*SQLPKG) on the server that later connections reuse, as JTOpen's
    /// "extended dynamic". Needs <see cref="Package"/>. The package is created through
    /// the host server on first use.
    /// </summary>
    public bool ExtendedDynamic
    {
        get => Flag("Extended Dynamic", false);
        set => this["Extended Dynamic"] = value;
    }

    /// <summary>
    /// The SQL package name: up to 6 characters, to which four characters describing the
    /// connection's settings are added (as JTOpen and ODBC do), so connections with
    /// different settings never share a package.
    /// </summary>
    public string Package
    {
        get => TryGetValue("Package", out var v) ? v?.ToString() ?? "" : "";
        set => this["Package"] = value;
    }

    /// <summary>The library for the SQL package (default QGPL).</summary>
    public string PackageLibrary
    {
        get => TryGetValue("Package Library", out var v) && v?.ToString() is { Length: > 0 } lib ? lib : "QGPL";
        set => this["Package Library"] = value;
    }

    /// <summary>
    /// Which statements go in the package: "default" (those with parameter markers, and
    /// INSERT ... SELECT) or "select" (also every SELECT).
    /// </summary>
    public string PackageCriteria
    {
        get => TryGetValue("Package Criteria", out var v) && v?.ToString() is { Length: > 0 } c ? c : "default";
        set => this["Package Criteria"] = value;
    }

    // Package name suffix characters, as JTOpen JDPackageManager and ODBC use them.
    private const string SuffixInvariant = "9876543210ZYXWVUTSRQPONMLKJIHGFEDCBA";

    /// <summary>The package to use, with its settings suffix; null if extended dynamic support is off.</summary>
    internal SharpSeries.HostServer.SqlPackage? SqlPackage
    {
        get
        {
            if (!ExtendedDynamic) return null;
            string name = Package.Trim();
            if (name.Length == 0)
                throw new ArgumentException("Extended Dynamic needs a Package name in the connection string.");
            name = (name.Length > 6 ? name[..6] : name).ToUpperInvariant().Replace(' ', '_');
            bool system = Naming.Trim().Equals("System", StringComparison.OrdinalIgnoreCase);
            // JTOpen's four suffix characters for this provider's fixed settings: hex
            // literals as characters (0); commit mode *NONE (0) with ISO dates (5); a
            // period decimal separator (0), the naming (n) and '-' date separator (1);
            // ISO times (2) with '.' separator (0).
            string suffix = new string(new[]
            {
                SuffixInvariant[0],
                SuffixInvariant[(0 << 3) | 5],
                SuffixInvariant[(0 << 4) | ((system ? 1 : 0) << 3) | 1],
                SuffixInvariant[(2 << 2) | 0],
            });
            return new(name + suffix, PackageLibrary.Trim().ToUpperInvariant());
        }
    }

    /// <summary>
    /// When a statement ignores a cancel (a CL command run through QCMDEXC, such as
    /// DLYJOB), end its server job with ENDJOB *IMMED once the cancel grace period has
    /// passed, rather than leave it running (default true). The session is discarded
    /// either way.
    /// </summary>
    public bool CancelEndsJob
    {
        get => Flag("Cancel Ends Job", true);
        set => this["Cancel Ends Job"] = value;
    }

    /// <summary>
    /// The CCSID used to encode and decode data queue entries and keys (default 37).
    /// SQL does not use it: each result column carries its own CCSID from the server,
    /// and statement text is sent as UTF-16.
    /// </summary>
    public int Ccsid 
    { 
        get => TryGetValue("CCSID", out var v) && int.TryParse(v?.ToString(), out var c) ? c : 37; 
        set => this["CCSID"] = value; 
    }

    /// <summary>
    /// Whether the connection only runs queries: ExecuteNonQuery is refused, and readers
    /// accept only a single SELECT, VALUES or WITH query that does not change data.
    /// </summary>
    public bool ReadOnly
    {
        get => TryGetValue("Read Only", out var v) && bool.TryParse(v?.ToString(), out var b) && b;
        set => this["Read Only"] = value;
    }

    /// <summary>
    /// Whether sessions are pooled and reused (default true). With pooling off, Close
    /// signs off and every Open signs on again.
    /// </summary>
    public bool Pooling
    {
        get => !TryGetValue("Pooling", out var v) || !bool.TryParse(v?.ToString(), out var b) || b;
        set => this["Pooling"] = value;
    }

    /// <summary>
    /// Whether Open enlists the connection in the ambient TransactionScope, if there is one
    /// (default true). Key: <c>Enlist</c>.
    /// </summary>
    public bool Enlist
    {
        get => !TryGetValue("Enlist", out var v) || !bool.TryParse(v?.ToString(), out var b) || b;
        set => this["Enlist"] = value;
    }

    /// <summary>
    /// The most sessions open at once for this connection string, in use or idle
    /// (default 100). Open waits for a free one up to <see cref="ConnectionTimeout"/>.
    /// </summary>
    public int MaxPoolSize
    {
        get => TryGetValue("Max Pool Size", out var v) && int.TryParse(v?.ToString(), out var n) && n > 0 ? n : 100;
        set => this["Max Pool Size"] = value;
    }

    /// <summary>
    /// Seconds Open may take, covering both the wait for a pooled session and signing on
    /// (default 30; 0 waits indefinitely).
    /// </summary>
    public int ConnectionTimeout
    {
        get => TryGetValue("Connection Timeout", out var v) && int.TryParse(v?.ToString(), out var n) && n >= 0 ? n : 30;
        set => this["Connection Timeout"] = value;
    }

    /// <summary>The pool limits this connection string asks for.</summary>
    internal SharpSeries.Pool.PoolOptions PoolOptions => new(
        Math.Max(MaxPoolSize, MinPoolSize),
        ConnectionTimeout == 0 ? Timeout.InfiniteTimeSpan : TimeSpan.FromSeconds(ConnectionTimeout),
        TimeSpan.FromSeconds(ConnectionIdleTimeout))
    {
        MinPoolSize = MinPoolSize,
        ConnectionLifetime = TimeSpan.FromSeconds(ConnectionLifetime),
    };

    /// <summary>
    /// Ask the server to compress its replies with run-length encoding (default true, as
    /// JTOpen's "data compression"): rows padded with blanks or zeros shrink a lot on a slow
    /// link. Key: <c>Data Compression</c>.
    /// </summary>
    public bool DataCompression
    {
        get => !TryGetValue("Data Compression", out var v) || !bool.TryParse(v?.ToString(), out var b) || b;
        set => this["Data Compression"] = value;
    }

    /// <summary>
    /// Sessions the pool keeps signed on even when idle (default 0). After the first Open,
    /// the pool signs on the rest in the background. Key: <c>Min Pool Size</c>.
    /// </summary>
    public int MinPoolSize
    {
        get => TryGetValue("Min Pool Size", out var v) && int.TryParse(v?.ToString(), out var n) && n > 0 ? n : 0;
        set => this["Min Pool Size"] = value;
    }

    /// <summary>
    /// Seconds a session may live before the pool closes it instead of reusing it; 0 (the
    /// default) for no limit. Key: <c>Connection Lifetime</c> (or <c>Load Balance Timeout</c>).
    /// </summary>
    public int ConnectionLifetime
    {
        get => (TryGetValue("Connection Lifetime", out var v) || TryGetValue("Load Balance Timeout", out v)) && int.TryParse(v?.ToString(), out var n) && n > 0 ? n : 0;
        set => this["Connection Lifetime"] = value;
    }

    /// <summary>
    /// Seconds a pooled session may sit idle before it is closed (default 300); sessions
    /// up to Min Pool Size are kept. Key: <c>Connection Idle Timeout</c>.
    /// </summary>
    public int ConnectionIdleTimeout
    {
        get => TryGetValue("Connection Idle Timeout", out var v) && int.TryParse(v?.ToString(), out var n) && n > 0 ? n : 300;
        set => this["Connection Idle Timeout"] = value;
    }

    /// <summary>
    /// Seconds of idleness before TCP keep-alive probes start, so a firewall does not drop
    /// a quiet session; 0 (the default) leaves keep-alive off. Key: <c>Keep Alive</c>
    /// (<c>true</c> means 60).
    /// </summary>
    public int KeepAlive
    {
        get
        {
            if (!TryGetValue("Keep Alive", out var v)) return 0;
            var text = v?.ToString();
            if (bool.TryParse(text, out var on)) return on ? 60 : 0;
            return int.TryParse(text, out var n) && n > 0 ? n : 0;
        }
        set => this["Keep Alive"] = value;
    }
}
