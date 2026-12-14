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
            return new(system, schema.Length > 0 ? schema : null, database.Length > 0 ? database : null);
        }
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
        MaxPoolSize,
        ConnectionTimeout == 0 ? Timeout.InfiniteTimeSpan : TimeSpan.FromSeconds(ConnectionTimeout),
        SharpSeries.Pool.PoolOptions.Default.IdleTimeout);
}
