# User Guide: SharpSeries — C# ADO.NET Provider for IBM i Db2

Welcome to the **SharpSeries** driver user guide. This library is a high-performance ADO.NET data provider built specifically for IBM DB2 on iSeries (AS/400, System i). It speaks the IBM i database host server protocol (the one JTOpen uses; not DRDA) directly in pure, managed C# without requiring any proprietary IBM binaries or client access licenses.

## Table of Contents
1. [Installation](#installation)
2. [Connection Strings](#connection-strings)
3. [Connecting to the Database](#connecting-to-the-database)
4. [Executing Commands](#executing-commands)
5. [Reading Data](#reading-data)
6. [Transactions](#transactions)
7. [Auto-Commit Behavior](#auto-commit-behavior)
8. [IBM i Data Queues](#ibm-i-data-queues)
9. [IBM i Integrated File System (IFS)](#ibm-i-integrated-file-system-ifs)
10. [CL Commands, Program Calls and System APIs](#cl-commands-program-calls-and-system-apis)
11. [Spooled Files](#spooled-files)
12. [Record-Level Access](#record-level-access)
13. [iSeries Specifics](#iseries-specifics)
14. [Samples](#samples)
15. [License](#license)

---

## Installation

Currently, the driver is available as a local project reference. To use it in your .NET application, add a reference to the `SharpSeries.csproj` file:

```bash
dotnet add reference /path/to/SharpSeries/SharpSeries.csproj
```

The library targets `net10.0`, `net8.0` and `netstandard2.0`; NuGet picks the closest one
for your project. The `netstandard2.0` build is for .NET Framework 4.6.2 and later, Mono and
other .NET Standard 2.0 hosts, and brings in `System.Memory`, `Microsoft.Bcl.AsyncInterfaces`,
`Microsoft.Bcl.HashCode`, `System.Threading.Tasks.Extensions` and
`System.Text.Encoding.CodePages`. It has everything else, but these are missing because
.NET Standard 2.0 lacks them:

| Feature | On `netstandard2.0` |
|---|---|
| `Db2Batch` / `connection.CreateBatch()` (ADO.NET `DbBatch`) | Not available; run the commands one by one in a transaction |
| `DateOnly` / `TimeOnly` parameters and `GetFieldValue<DateOnly>` | Not available; use `DateTime` and `TimeSpan` |
| `KeepAlive` probe timing | Keep-alive is switched on, but the operating system's probe timing applies |
| TLS | Works; the log names the cipher algorithm rather than the full cipher suite |
| `DbTransaction` savepoints, `CommitAsync`, `DisposeAsync` | Present as ordinary public methods on the `Db2` types rather than base-class overrides, so call them on `Db2Transaction`, `Db2Connection` and so on, not on `DbTransaction` |

---

## Connection Strings

The `Db2Connection` uses standard ADO.NET connection strings. The following parameters are supported:

| Parameter | Description | Default |
|-----------|-------------|---------|
| **Server** | The hostname or IP address of the IBM i system | (required) |
| **Port** | Host server port to connect to directly (the database server is usually 8471). When empty, the driver asks the IBM i Server Mapper on port 449, which is the usual choice. | (empty) |
| **Database** | Relational database (RDB) name, such as an independent ASP's database. Empty uses the system database. A name the server does not know fails Open. `Db2Connection.Database` reports the RDB actually in use. | (empty) |
| **Default Schema** | Schema for unqualified names. Empty leaves the server default: the user profile's name with SQL naming, the library list with system naming. Upper-cased unless delimited, which the connection string needs in single quotes: `Default Schema='"MyLib"'`. | (empty) |
| **Libraries** | Libraries for the server job's library list, separated by commas or spaces (JTOpen's "libraries"). Without `*LIBL` the list replaces the user part of the library list; with it, libraries before `*LIBL` go in front of the job's list and the ones after it at the end: `Libraries=APPLIB,*LIBL,UTILLIB`. With SQL naming and no Default Schema, the first library becomes the default schema; a Default Schema not in the list is added at its front. A library that does not exist or is already in the list is skipped with a warning in the log. | (empty) |
| **User ID** | Your IBM i user profile | (required) |
| **Password** | Your IBM i password or pass-phrase. Works at every password level (QPWDLVL 0–4): DES, SHA-1 or SHA-512 substitutes, as the server asks. | (required) |
| **Additional Authentication Factor** | The current multi-factor authentication code (TOTP) for a server with MFA on (IBM i 7.6). Sent only when the server asks for one. Every new server session signs on again, so pooled and side sessions opened after the code expires fail: keep a connection open, or give a fresh code. | (empty) |
| **Naming** | Naming convention: `SQL` (schema.table) or `System` (library/file) | `SQL` |
| **CCSID** | Character set for data queue entries and keys. SQL ignores it: each result column carries its own CCSID. | `37` (US English) |
| **Read Only** | Set to `true` to open the connection in read-only mode. `ExecuteNonQuery` is refused, and `ExecuteReader` / `ExecuteScalar` accept only a single SELECT, VALUES or WITH query with no data-change table reference (`FINAL TABLE (INSERT ...)`). CALL is refused. Queries also run under commitment control and are rolled back when the reader closes, which catches most changes made by functions a query calls (see [Read-only connections](#read-only-connections)). | `false` |
| **Pooling** | Reuse signed-on sessions. With `false`, every `Open` signs on and every `Close` signs off. | `true` |
| **Enlist** | Open inside a `TransactionScope` joins its transaction. See [TransactionScope](#transactionscope). | `true` |
| **Max Pool Size** | Most sessions open at once for this connection string, in use or idle. `Open` waits for one to come free. | `100` |
| **Min Pool Size** | Sessions the pool keeps signed on for this connection string. After the first `Open` the pool fills up to this many in the background, and the idle timeout never closes them below it. | `0` |
| **Connection Lifetime** (or **Load Balance Timeout**) | Seconds a session may live. An older session is signed off when it is returned instead of being pooled. `0` means no limit. | `0` |
| **Connection Idle Timeout** | Seconds a session may sit idle in the pool before it is signed off. | `300` |
| **Keep Alive** | Seconds of idleness after which TCP keep-alive probes check the connection, so a firewall or NAT does not drop a quiet session. `true` means 60; `0` or `false` turns it off. | `0` |
| **Data Compression** | Ask the database server to compress its replies with run-length encoding, as JTOpen's `data compression` does. Rows padded with blanks or zeros shrink several times over; turn it off only to save a little CPU on a fast LAN. | `true` |
| **Connection Timeout** | Seconds `Open` may take, covering both the wait for a pooled session and signing on. `0` waits indefinitely. Throws `TimeoutException`. | `30` |
| **Encrypt** (or **SSL**, **Secure**) | Encrypt the connection with TLS, using the host servers' secure ports (`as-database-s`, normally 9471; `as-dtaq-s`, 9472). The server needs a certificate assigned to its host servers in Digital Certificate Manager. See [TLS](#tls). | `false` |
| **TrustServerCertificate** | With `Encrypt`, accept any server certificate. Only for test systems with self-signed certificates: the traffic is encrypted but the server is not authenticated. | `false` |
| **LOB Threshold** | BLOB, CLOB, DBCLOB and XML values up to this many bytes arrive with their row; larger ones are read from the server when you ask for the value. 0 to 15728640. | `15728640` |
| **Extended Dynamic** | Keep prepared statements in an SQL package on the server, as JTOpen's `extended dynamic`. Needs `Package`. See [SQL Packages](#sql-packages). | `false` |
| **Package** | SQL package name, up to 6 characters. Four characters describing the connection's settings are added, as JTOpen and ODBC do. | (empty) |
| **Package Library** | Library for the SQL package. | `QGPL` |
| **Package Criteria** | `default`: keep statements with parameter markers, and INSERT ... SELECT. `select`: also every SELECT. | `default` |
| **Cancel Ends Job** | When a statement ignores a cancel (a CL command through QCMDEXC), end its server job with ENDJOB \*IMMED after the 10-second grace period. | `true` |

**Example:**
```text
Server=192.168.1.100;User ID=MYUSER;Password=MYPASS;Naming=SQL;
```

**Read-only example:**
```text
Server=192.168.1.100;User ID=MYUSER;Password=MYPASS;Read Only=true;
```

---

## Connecting to the Database

Connecting is as simple as using any other ADO.NET provider. The driver automatically handles connection pooling in the background to maximize performance.

```csharp
using SharpSeries.Data;

string connString = "Server=10.0.0.5;User ID=admin;Password=secret;";

using (var connection = new Db2Connection(connString))
{
    await connection.OpenAsync();
    Console.WriteLine("Connected!");
}
// Connection is automatically returned to the pool on Dispose
```

### Connection Pooling

`Close()` and `Dispose()` return the session to a pool, keyed by the exact connection
string. The pool only hands out sessions it can trust:

- **Cleaned before reuse.** Closing a connection closes any cursors that unclosed readers
  left open and rolls back an uncommitted transaction. A session that cannot be cleaned is
  disconnected instead.
- **Health-checked.** A session whose socket failed, whose server hung up, or whose
  request was cancelled before its reply arrived is never pooled. Idle sessions are
  closed after 5 minutes (`Connection Idle Timeout`), except the `Min Pool Size` the pool
  keeps, and sessions older than `Connection Lifetime` are not reused.
- **One owner at a time.** A connection supports one operation at a time. A second
  thread using the same connection while a request is outstanding gets an
  `InvalidOperationException` ("busy") instead of someone else's reply. Use one
  connection per thread.
- **Readers belong to their connection.** After the connection closes, its readers stop
  working: `Read()` throws.
- **No inherited session state.** A session on which a statement may have changed state
  for the next user is disconnected instead of pooled: SET SCHEMA, SET PATH and other
  `SET` statements (except SET TRANSACTION), CL commands through `QSYS2.QCMDEXC`
  (library list, job attributes, overrides), `DECLARE GLOBAL TEMPORARY TABLE`, and DDL
  naming QTEMP. The next `Open` gets a fresh server job. Procedures that change these
  internally cannot be seen; avoid them on pooled connections, or set `Pooling=false`.

`Db2Connection.ClearPool(connection)` signs off the idle sessions of that connection's
pool, and sessions in use are signed off when they are returned instead of being pooled.
`Db2Connection.ClearAllPools()` does the same for every pool, for example after the server
restarted its host servers.

---

## Executing Commands

### ExecuteNonQuery — INSERT, UPDATE, DELETE, DDL

```csharp
using var command = connection.CreateCommand();
command.CommandText = "UPDATE MYLIB.CUSTOMERS SET STATUS = 'ACTIVE' WHERE ID = 123";

int rowsAffected = command.ExecuteNonQuery();
Console.WriteLine($"{rowsAffected} rows updated.");
```

### Parameters

Use `?` markers and add one parameter per marker, in order. Values are bound on the
server and never become part of the SQL text, so no escaping is needed and quotes,
semicolons or comment markers in a value are just data.

```csharp
using var command = connection.CreateCommand();
command.CommandText = "SELECT NAME FROM MYLIB.CUSTOMERS WHERE ID = ? AND STATUS = ?";
command.Parameters.Add(new Db2Parameter { Value = 123 });
command.Parameters.Add(new Db2Parameter { Value = "ACTIVE" });
```

A value is sent in the type of its .NET value and the server converts it to the
column's type, as for any host variable: strings as UTF-16 (DBCLOB beyond 16,370
characters), integers, `decimal` as DECIMAL(31), `double`, `DateTime` / `DateOnly` /
`TimeOnly` / `TimeSpan` / `DateTimeOffset` as ISO text, `byte[]` as VARBINARY (BLOB
beyond 32,739 bytes), `bool` as SMALLINT 1/0 (which BOOLEAN, numeric and character
columns accept), `Guid` as text. A null value (`null` or `DBNull.Value`) takes its type
from `DbType`. The number of markers must match the number of parameters; markers inside
literals, delimited identifiers and comments do not count.

Parameters can also be named. Write `@name` or `:name` in the SQL and give each parameter
that name, with or without the prefix; the order of the parameters no longer matters and a
name may appear more than once. A marker is only treated as named when a parameter of that
name exists, so `@` and `:` elsewhere (in literals, comments, labels such as `L1:`) are left
alone. One statement uses either named markers or `?` markers, not both.

```csharp
command.CommandText = "SELECT NAME FROM MYLIB.CUSTOMERS WHERE STATUS = @status AND (ID = @id OR PARENT = @id)";
command.Parameters.Add(new Db2Parameter("@id", 123));
command.Parameters.Add(new Db2Parameter("@status", "ACTIVE"));
```

A string stored in an EBCDIC column goes through the server's conversion from UTF-16 to
the column's CCSID. Characters the CCSID cannot hold are replaced, or mapped to a
look-alike (CCSID 37 stores a full-width apostrophe as `'`).

### Stored Procedures and Output Parameters

`Output` and `InputOutput` parameters receive their values when the call returns, and a
`ReturnValue` parameter (which has no marker) receives the procedure's `RETURN` value.
`CommandType.StoredProcedure` writes the `CALL` for you:

```csharp
using var command = connection.CreateCommand();
command.CommandType = CommandType.StoredProcedure;
command.CommandText = "MYLIB.GET_BALANCE";          // CALL MYLIB.GET_BALANCE(?, ?)
var status = new Db2Parameter { Direction = ParameterDirection.ReturnValue };
var balance = new Db2Parameter { Direction = ParameterDirection.Output };
command.Parameters.Add(status);
command.Parameters.Add(new Db2Parameter { Value = 123 });
command.Parameters.Add(balance);
command.ExecuteNonQuery();
Console.WriteLine($"{balance.Value} (status {status.Value})");
```

Output values come back in the parameter's declared SQL type.

Limits:

- With `CommandType.StoredProcedure`, parameters are passed by position, in the order
  they are in `Parameters`; their names are not sent. To pass arguments by name
  (`P_ID => ?`) or skip one that has a default, write the `CALL` as `CommandType.Text`.
- A command may have one `ReturnValue` parameter.
- LOB output values (BLOB, CLOB, DBCLOB, XML) always come back whole. One declared
  larger than the connection's `LOB Threshold` (15 MB by default) is sent as a locator,
  and the provider reads it before the call returns, so it costs an extra round trip.
- Input/output parameters cannot be LOBs; pass the value in as an input parameter and
  return the result in an output parameter.
- `ExecuteNonQuery` sets output parameters but discards any result sets; use
  `ExecuteReader` to read them.
- A read-only connection refuses `CALL`.
- A procedure that changes the library list, schema or other job state is not noticed
  by connection pooling (see [Connection Pooling](#connection-pooling)).

Result sets a procedure returns (`DYNAMIC RESULT SETS`, cursors opened `WITH RETURN`) are
read with `ExecuteReader`: the reader starts on the first one, and `NextResult()` moves to
the next, returning `false` after the last. Output parameters are set as soon as
`ExecuteReader` returns. A procedure that returns no result set gives an empty reader.
Closing the reader early releases the result sets not yet read.

```csharp
command.CommandText = "CALL MYLIB.ORDERS_AND_LINES(?)";
command.Parameters.Add(new Db2Parameter { Value = 123 });
using var reader = command.ExecuteReader();
while (reader.Read()) Console.WriteLine($"order {reader.GetInt32(0)}");
reader.NextResult();
while (reader.Read()) Console.WriteLine($"  line {reader.GetInt32(0)}");
```

### Errors

A statement the server rejects throws `Db2Exception` (a `DbException`) carrying the
server's diagnostics: `SqlState`, `SqlCode`, `MessageId` (such as `SQL0204`), the
first-level text as the message and `SecondLevelText` with cause and recovery.
`IsTransient` is true for lock timeouts and deadlocks (SQLCODE -911, -913, -904).

```csharp
try { command.ExecuteNonQuery(); }
catch (Db2Exception ex) when (ex.SqlState == "23505")
{
    Console.WriteLine($"Duplicate key: {ex.Message}");
}
```

The connection stays usable after a `Db2Exception`. Outside a transaction a failed
statement changes nothing (each statement is atomic); inside one, the transaction is left
for you to roll back.

### ExecuteScalar — Return a Single Value

```csharp
using var command = connection.CreateCommand();
command.CommandText = "SELECT COUNT(*) FROM MYLIB.CUSTOMERS";

object result = command.ExecuteScalar();
Console.WriteLine($"Total customers: {result}");
```

### Timeouts and Cancelling

`CommandTimeout` (seconds, default 30, `0` for none) limits how long `ExecuteNonQuery`,
`ExecuteScalar` and `ExecuteReader` may run, and applies again to each later request a
reader makes: every block of rows `Read()` fetches and every LOB value read through a
locator. When it
expires the driver asks the server to cancel the statement, as JTOpen does, over a short
second connection that names the server job running it. The statement ends with
SQL0952, the command throws `TimeoutException`, and the connection stays usable.

`Cancel()` (from another thread) and cancelling the token of an `...Async` call do the
same; the command then throws the server's error, or `OperationCanceledException` for a
token. Work the server cannot interrupt, such as a CL command run through
`QSYS2.QCMDEXC` (`DLYJOB`, a long `CPYF`), is waited for 10 more seconds. After that the
driver gives up on the session, which is discarded rather than pooled, and ends the
server job with `ENDJOB OPTION(*IMMED)` so the command stops too. That needs the
authority to end the job (it runs as QUSER; \*JOBCTL special authority is enough); if
the server refuses, a warning is logged and the job runs on until the command ends. Set
`Cancel Ends Job=false` to leave such jobs running.

### Prepared Statements

Without `Prepare()`, a statement is prepared by the server each time it runs: one round
trip for a statement without parameters, two with them. `Prepare()` prepares it once and
keeps it on the server, so each later run of the command (with new parameter values) is a
single round trip and the server does not parse it again. This is worth doing for a
statement run many times in a loop.

```csharp
using var insert = connection.CreateCommand();
insert.CommandText = "INSERT INTO MYLIB.ITEMS VALUES (?, ?)";
var id = new Db2Parameter { DbType = DbType.Int32 };
var name = new Db2Parameter { DbType = DbType.String, Size = 40 };
insert.Parameters.Add(id);
insert.Parameters.Add(name);
insert.Prepare();
foreach (var item in items)
{
    id.Value = item.Id;
    name.Value = item.Name;
    insert.ExecuteNonQuery();
}
```

The prepared statement belongs to the command and the connection's server session.
Changing `CommandText` or `CommandType`, or disposing the command, releases it. If the
connection was closed and opened again in between, the command prepares the statement
again on its next run. While a reader of the command's own query is still open, running
the command again works too: that run is prepared on its own, as an unprepared one. Keep the
parameters' types the same between runs: the server prepared the statement for them.

### Batches

`Db2Batch` (the ADO.NET `DbBatch`, from `connection.CreateBatch()`) runs several commands in
order. Consecutive commands with the same `INSERT ... VALUES (?, ...)` text, whose values
are all parameter markers, are sent together as one blocked insert: all their rows go in
one request (up to 32,000 rows, or about 8 MB, per request), as JTOpen's `executeBatch`
does. Loading thousands of rows then costs a few round trips instead of one per row.

```csharp
using var batch = connection.CreateBatch();
foreach (var item in items)
{
    var insert = new Db2BatchCommand("INSERT INTO MYLIB.ITEMS (ID, NAME) VALUES (@id, @name)");
    insert.Parameters.Add(new Db2Parameter("@id", item.Id));
    insert.Parameters.Add(new Db2Parameter("@name", item.Name));
    batch.BatchCommands.Add(insert);
}
int inserted = await batch.ExecuteNonQueryAsync();
```

- Other commands (UPDATE, DELETE, a different INSERT, a CALL) run one at a time, in order.
- The server reports one row count for a blocked insert; each of its commands gets
  `RecordsAffected` 1 when every row went in.
- Rows whose values cannot share one format (a LOB value, or types the server cannot
  convert to the column) are inserted one by one instead.
- A failing command stops the batch. Commands before it stay done unless the batch runs in
  a transaction (`batch.Transaction`) that is rolled back; under `*NONE` the rows a failing
  blocked insert wrote before the bad row also stay.
- Only the last command may return rows (`ExecuteReader`).

---

## Reading Data

To read result sets, use a `Db2DataReader`. The reader receives the first block of rows when the query opens and fetches further blocks from the server as `Read()` / `ReadAsync()` reaches the end of each one, so large result sets are read in full without being held in memory all at once.

```csharp
using var command = connection.CreateCommand();
command.CommandText = "SELECT ID, NAME, BALANCE FROM MYLIB.CUSTOMERS";

using (var reader = command.ExecuteReader())
{
    while (reader.Read())
    {
        Console.WriteLine($"ID={reader["ID"]}, Name={reader["NAME"]}, Balance={reader["BALANCE"]}");
    }
}
// The cursor is automatically closed when the reader is disposed
```

### Column Types

`GetValue` returns the following .NET types. A value the driver cannot represent exactly
throws instead of coming back wrong: an `OverflowException` for numbers that do not fit a
`decimal` (read them as described below), an `InvalidDataException` for malformed data,
and a `NotSupportedException` (naming a CAST that works) for types it cannot read, such
as DATALINK.

| Db2 type | .NET type | Notes |
|----------|-----------|-------|
| CHAR, VARCHAR, GRAPHIC, VARGRAPHIC | `string` | CHAR and GRAPHIC are right-trimmed of padding blanks; VARCHAR values are returned exactly as stored. |
| CHAR / VARCHAR FOR BIT DATA, BINARY, VARBINARY, ROWID | `byte[]` | |
| SMALLINT, INTEGER, BIGINT | `short`, `int`, `long` | |
| REAL, DOUBLE | `float`, `double` | |
| DECIMAL, NUMERIC, DECFLOAT | `decimal` | Digits beyond `decimal`'s 28-29 are rounded (half away from zero). A whole part too large for `decimal`, and DECFLOAT NaN or infinity, throw `OverflowException`: read those with `GetFieldValue<Db2Decimal>`. |
| DATE, TIMESTAMP | `DateTime` | TIMESTAMP fractions beyond 7 digits are truncated to .NET's 100 ns resolution. |
| TIME | `TimeSpan` | |
| BOOLEAN | `bool` | |
| BLOB | `byte[]` | |
| CLOB, DBCLOB, XML | `string` | A CLOB with CCSID 65535 is `byte[]`. |

`GetFieldValue<T>` also reads DATE as `DateOnly`, TIME as `TimeOnly`, and DATE or
TIMESTAMP as `DateTimeOffset` (the IBM i value carries no time zone, so the offset is
zero). For a null value a nullable type (`int?`, `DateOnly?`, ...) gives `null` and any
other type throws `InvalidCastException`. `GetStream` gives a read-only stream over a
binary value, and `GetTextReader` a reader over a text value (empty for null).

When it signs on, the connection asks the server for ISO dates and times, so results
never depend on the job's date format, which may otherwise be a two-digit-year `*MDY`. It
also asks for the super extended data formats and, once the server has named its
release, declares the client capabilities that release understands, as JTOpen does
(BOOLEAN and 128-byte names from V7R5, the V7R1 set for V7R1 to V7R4, and so on).

### Large Decimals

DECIMAL and NUMERIC hold up to 63 digits and DECFLOAT(34) 34 digits with a large
exponent; `decimal` holds 28-29. For those, read the exact value:

```csharp
Db2Decimal exact = reader.GetFieldValue<Db2Decimal>(0);   // or reader.GetDb2Decimal(0)
string text = exact.ToString();                            // "9999999999999999999999999999999"
BigInteger whole = reader.GetFieldValue<BigInteger>(0);    // whole numbers
double approximate = reader.GetDouble(0);
```

`GetString` returns the exact digits too. `Db2Decimal` also represents DECFLOAT's NaN
and infinities (`IsNaN`, `IsInfinity`), and converts to `decimal` with `(decimal)value`
or `ToDecimal()` when it fits.

### LOBs

BLOB, CLOB, DBCLOB and XML values up to the `LOB Threshold` (15 MB by default) arrive with
their row. Larger ones arrive as locators, and the value is read from the server, in
4 MB pieces, when you call `GetValue`, `GetString` or `GetBytes` while the reader is on
that row. A locator is valid only until the reader moves on or the transaction ends.
Lower the threshold to keep large values out of rows you do not read.

### Column Metadata and DataTable

`GetName`, `GetOrdinal` (exact match first, then case-insensitive), `GetDataTypeName` and
`GetFieldType` describe each column. `GetSchemaTable()` returns the standard schema table:
column name, ordinal, size (characters for strings, bytes for binary), precision and scale
for decimal types, .NET type, nullability, and the Db2 type name and CCSID. That makes
`DataTable.Load(reader)` and `GetColumnSchema()` work. For a column taken straight from a
table it also gives the base schema, table and column names, `IsKey` (part of a primary
key or unique constraint), `IsUnique` (a unique key on its own), `IsAutoIncrement` (an
identity column) and `IsAliased`; expressions have `IsExpression` set and no base names.

```csharp
var table = new DataTable();
table.Load(command.ExecuteReader());
```

### DataAdapter and CommandBuilder

`Db2DataAdapter` fills a `DataTable` or `DataSet` and writes its changes back. A
`Db2CommandBuilder` writes the INSERT, UPDATE and DELETE for a single-table SELECT from the
key and base-column information the server sends with the query, so the table needs a
primary key or unique constraint. Identity and expression columns are left out of the
statements it writes. `Db2ProviderFactory` creates both, for code written against
`DbProviderFactory`.

```csharp
using var adapter = new Db2DataAdapter("SELECT ID, NAME, AMOUNT FROM MYLIB.ITEMS", connection);
using var builder = new Db2CommandBuilder(adapter);
var table = new DataTable();
adapter.Fill(table);
table.Rows[0]["NAME"] = "renamed";
adapter.Update(table);
```

`Db2CommandBuilder.DeriveParameters(command)` fills a stored procedure command's parameters
(name, direction, type, size, precision and scale) from the catalog, QSYS2.SYSPARMS. An
unqualified procedure name is looked up in the default schema, or with system naming in
the library list (first library first). A name with no procedure throws
`InvalidOperationException`. If the name is overloaded, one of the procedures is read.

### Schema Collections

`connection.GetSchema(collection, restrictions)` returns catalog information as a
`DataTable`. `GetSchema()` lists the collections. Restrictions are exact names, upper-case
unless the object was created with a quoted name; `null` matches everything.

| Collection | Restrictions | Source |
|---|---|---|
| Schemas | SCHEMA_NAME | QSYS2.SYSSCHEMAS |
| Tables | TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE (TABLE, VIEW, ALIAS, MATERIALIZED QUERY TABLE, LOGICAL FILE) | QSYS2.SYSTABLES |
| Columns | TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME | QSYS2.SYSCOLUMNS |
| Views | TABLE_SCHEMA, TABLE_NAME | QSYS2.SYSVIEWS |
| Procedures | ROUTINE_SCHEMA, ROUTINE_NAME | QSYS2.SYSPROCS |
| ProcedureParameters | SPECIFIC_SCHEMA, SPECIFIC_NAME, PARAMETER_NAME | QSYS2.SYSPARMS |
| Indexes, IndexColumns | TABLE_SCHEMA, TABLE_NAME, INDEX_NAME | QSYS2.SYSINDEXES, SYSKEYS |
| PrimaryKeys | TABLE_SCHEMA, TABLE_NAME | QSYS2.SYSCST, SYSKEYCST |
| ForeignKeys | TABLE_SCHEMA, TABLE_NAME, CONSTRAINT_NAME | QSYS2.SYSCST, SYSREFCST |

The standard MetaDataCollections, DataSourceInformation, DataTypes, Restrictions and
ReservedWords collections need no server and work on a closed connection.

```csharp
var columns = connection.GetSchema("Columns", new[] { "MYLIB", "ITEMS" });
foreach (DataRow row in columns.Rows)
    Console.WriteLine($"{row["COLUMN_NAME"]} {row["DATA_TYPE"]}({row["LENGTH"]})");
```

---

## Transactions

`BeginTransaction()` puts the connection under IBM i commitment control (it runs `SET TRANSACTION ISOLATION LEVEL ...` on the server). Until the transaction is committed or rolled back, every command on the connection runs inside it and nothing is committed automatically. Disposing a transaction that was neither committed nor rolled back rolls it back, and so does closing the connection.

| `IsolationLevel` | IBM i commitment control level |
|---|---|
| `ReadUncommitted` | `*CHG` |
| `ReadCommitted` (default) | `*CS` |
| `RepeatableRead` | `*ALL` |
| `Serializable` | `*RR` |

Tables changed inside a transaction must be journaled, as IBM i requires for any commitment control; otherwise the statement fails with SQL7008. After the transaction ends the connection returns to no commitment control (`*NONE`) and auto-commit.

```csharp
using var transaction = connection.BeginTransaction();

try
{
    using var command1 = connection.CreateCommand();
    command1.Transaction = transaction;
    command1.CommandText = "INSERT INTO MYLIB.LOG (ENTRY) VALUES ('Event 1')";
    command1.ExecuteNonQuery();

    using var command2 = connection.CreateCommand();
    command2.Transaction = transaction;
    command2.CommandText = "INSERT INTO MYLIB.LOG (ENTRY) VALUES ('Event 2')";
    command2.ExecuteNonQuery();

    transaction.Commit();
    Console.WriteLine("Transaction committed.");
}
catch (Exception ex)
{
    transaction.Rollback();
    Console.WriteLine($"Transaction rolled back: {ex.Message}");
}
```

### Savepoints

`Save(name)` sets a savepoint in the transaction, `Rollback(name)` undoes the work done
since it, and `Release(name)` drops it. They run `SAVEPOINT name ON ROLLBACK RETAIN
CURSORS`, `ROLLBACK TO SAVEPOINT name` and `RELEASE SAVEPOINT name`. A name that is not
an ordinary SQL identifier is quoted.

```csharp
using var tx = connection.BeginTransaction();
// ... insert the order ...
tx.Save("lines");
try { /* ... insert the lines ... */ }
catch (Db2Exception) { tx.Rollback("lines"); }
tx.Commit();
```

`CommitAsync` and `RollbackAsync` run asynchronously.

### TransactionScope

A connection opened inside a `System.Transactions.TransactionScope` joins its transaction
(set `Enlist=false` to opt out, or call `EnlistTransaction` yourself). The work runs under
commitment control at the scope's isolation level and is committed when the scope
completes, or rolled back when it is disposed without `Complete()`. Closing the connection
inside the scope keeps its session for the scope: opening another connection with the same
connection string in the same scope picks that session up again, so both see one
transaction. The transaction is single-phase only: it cannot be promoted to a distributed
transaction, so a second connection with a different connection string, or another
resource manager, in the same scope throws `TransactionPromotionException`. While enlisted,
`BeginTransaction()` is refused.

```csharp
using (var scope = new TransactionScope())
{
    using (var connection = new Db2Connection(connectionString))
    {
        connection.Open();
        // ... commands ...
    }
    scope.Complete();
}
```

---

## Auto-Commit Behavior

**Without** an explicit transaction, the connection runs with no commitment control (`*NONE`), as JTOpen does with auto-commit on: each statement's changes are permanent as soon as it completes, and the driver sends no COMMIT. This means:

- **INSERT / UPDATE / DELETE / DDL** — take effect immediately; tables need not be journaled.
- **Failed statements** — change nothing; no uncommitted state is left on the connection.
- **Open readers** — are not disturbed by other statements on the same connection, so you can, for example, update rows one at a time while reading a query over them.

A `Read Only=true` connection is the exception: it runs its queries under commitment control and rolls each back when its reader closes (see [Read-only connections](#read-only-connections)).

When an explicit transaction is started via `BeginTransaction()`, auto-commit is **not** applied: statements are neither committed after success nor rolled back after failure. You must call `Commit()` or `Rollback()` explicitly. Closing a data reader inside a transaction closes its cursor without committing.

---

## IBM i Data Queues

Besides SQL, SharpSeries speaks the native IBM i **Data Queue Host Server** protocol
(QZHQSSRV, service `as-dtaq`, typically port 8472). Data queues (`*DTAQ` objects) are the
fastest way to pass data between jobs asynchronously, and the API lives in the
`SharpSeries.DataQueues` namespace.

Data queues are not SQL objects, so they are reached through `DataQueueConnection`
rather than `Db2Connection` — but the connection string uses the same keys
(`Server`, `User ID`, `Password`, `CCSID`).

### Writing and Reading Entries (FIFO/LIFO)

```csharp
using SharpSeries.DataQueues;

using var connection = new DataQueueConnection("Server=myhost;User ID=MYUSER;Password=MYPASS;");
await connection.OpenAsync();

var queue = new DataQueue(connection, "ORDERQ", library: "APPLIB");

// Write: string entries are encoded with the connection CCSID; raw bytes are also accepted.
await queue.WriteAsync("Hello from SharpSeries");
await queue.WriteAsync(new byte[] { 0x01, 0x02, 0x03 });

// Read removes the oldest entry. waitSeconds: 0 = no wait, N = wait N seconds, -1 = wait forever.
// Returns null when no entry arrived within the wait period.
DataQueueEntry? entry = await queue.ReadAsync(waitSeconds: 30);
if (entry != null)
{
    Console.WriteLine(entry.GetString(connection.Ccsid));
}

// Peek reads the oldest entry without removing it.
DataQueueEntry? peeked = await queue.PeekAsync();
```

### Keyed Queues

Keyed queues store each entry under a key (1-256 bytes). Reads select an entry by key
comparison — `Equal`, `NotEqual`, `LessThan`, `LessThanOrEqual`, `GreaterThan`,
`GreaterThanOrEqual` (keys compare as unsigned byte strings; matching entries come
back first-in, first-out):

```csharp
var keyed = new KeyedDataQueue(connection, "ORDERQK", "APPLIB");

await keyed.WriteAsync(key: "CUST0042", data: "Order payload");

KeyedDataQueueEntry? e = await keyed.ReadAsync("CUST0042", KeySearchType.Equal, waitSeconds: 10);
if (e != null)
{
    Console.WriteLine($"{e.GetKeyString(connection.Ccsid)}: {e.GetString(connection.Ccsid)}");
}
```

### Sender Information and Attributes

If the queue was created with `SENDERINF(*YES)`, every entry carries information about
the job that wrote it:

```csharp
if (entry.SenderInfo != null)
{
    Console.WriteLine($"Sent by {entry.SenderInfo.JobNumber}/{entry.SenderInfo.UserName}/{entry.SenderInfo.JobName}");
}
```

`GetAttributesAsync` reports the queue's type, limits, and description:

```csharp
DataQueueAttributes attrs = await queue.GetAttributesAsync();
Console.WriteLine($"{attrs.QueueType}, max entry {attrs.MaxEntryLength} bytes");
```

### Creating, Clearing and Deleting Queues

```csharp
var queue = new DataQueue(connection, "ORDERQ", "APPLIB");
if (!await queue.ExistsAsync())
    await queue.CreateAsync(maxEntryLength: 1000,
        new DataQueueCreateOptions { SaveSenderInformation = true, Description = "Orders" });

await queue.ClearAsync();   // remove every entry
await queue.DeleteAsync();  // DLTDTAQ

var keyed = new KeyedDataQueue(connection, "ORDERQK", "APPLIB");
await keyed.CreateAsync(keyLength: 8, maxEntryLength: 1000);
await keyed.ClearAsync("CUST0042");  // remove only the entries with this key
```

`DataQueueCreateOptions` also sets the public `Authority` (default `*LIBCRTAUT`), `Lifo`
for a last-in first-out queue, and `ForceToAuxiliaryStorage`. A queue is created in a
named library or `*CURLIB`, never `*LIBL`.

### Synchronous Methods

Every data queue operation also has a blocking form without the `Async` suffix
(`Open`, `Write`, `Read`, `Peek`, `GetAttributes`, `Create`, `Clear`, `Delete`, `Exists`),
for code that cannot await.

### Behavior Notes
- **Waiting reads hold the session** — a `ReadAsync` with a wait time occupies the
  connection's server session until an entry arrives or the wait expires. Give each
  concurrent long-waiting consumer its own `DataQueueConnection`.
- **Sessions are pooled** — closing a `DataQueueConnection` returns the physical session
  to a pool, exactly like `Db2Connection`. Cancelling a read that is still waiting on the
  server leaves that session unusable (the server's reply is still to come), so it is
  disconnected instead of pooled.
- **Limits** — entries are at most 64512 bytes and keys 1 to 256 bytes; anything outside
  that throws `ArgumentException` before a request is sent.
- **Errors** — server rejections surface as `DataQueueException` with the raw
  `ReturnCode` and, when available, the CPF `MessageId` (e.g. `CPF9801` when the queue
  does not exist).

## IBM i Integrated File System (IFS)

`IfsConnection` and `IfsFileSystem` (namespace `SharpSeries.Ifs`) read and write stream
files and directories in the IFS over the file host server (QPWFSERVSO, service
`as-file`, port 8473; 9473 with `Encrypt=true`). The connection string keys are the same as
for `Db2Connection`; sessions are pooled the same way.

```csharp
using SharpSeries.Ifs;

await using var conn = new IfsConnection("Server=myibmi;User ID=me;Password=secret");
await conn.OpenAsync();
var fs = new IfsFileSystem(conn);

await fs.CreateDirectoryAsync("/home/me/out");
await fs.WriteAllTextAsync("/home/me/out/report.csv", "id,name\n1,Ann\n");   // tagged CCSID 1208
string csv = await fs.ReadAllTextAsync("/home/me/out/report.csv");          // decoded with the file's tag
await fs.WriteAllBytesAsync("/home/me/out/logo.png", pngBytes);               // tagged 65535 (binary)

foreach (var e in await fs.ListDirectoryAsync("/home/me/out", "*.csv"))
    Console.WriteLine($"{e.Name} {e.Length} {e.Modified:u} dir={e.IsDirectory}");

var info = await fs.GetInfoAsync("/home/me/out/report.csv");  // Length, dates, Ccsid, Owner
await fs.RenameAsync("/home/me/out/report.csv", "/home/me/out/old.csv", replace: true);
await fs.DeleteFileAsync("/home/me/out/old.csv");
await fs.DeleteDirectoryAsync("/home/me/out", recursive: true);
```

### Streams

`OpenAsync(path, FileMode, FileAccess, FileShare, ccsid)` returns an `IfsFileStream`, a
seekable `Stream` that reads and writes at its position. `OpenRead`, `OpenWrite`,
`Create` and `Append` are shortcuts. `FileMode` maps to the server's open options
(CreateNew = create or fail, Create = create or replace, Open = open or fail,
OpenOrCreate, Truncate, Append = open or create and write at the end); `FileShare`
says what other jobs may do with the file while it is open (None, Read, Write,
ReadWrite). `Flush` forces written data to disk.

```csharp
await using (var s = await fs.CreateAsync("/home/me/big.bin"))
    await source.CopyToAsync(s);
await using (var s = await fs.OpenReadAsync("/home/me/big.bin"))
{
    s.Seek(1_000_000, SeekOrigin.Begin);
    int n = await s.ReadAsync(buffer);
}
```

### Behavior Notes

- **CCSID tags** — a file gets its data CCSID when it is created (the `ccsid` argument;
  1208 for `WriteAllText`, 65535 for the binary methods). An existing file keeps its tag
  when it is overwritten. Data is never converted by the server; `ReadAllText` decodes
  with the file's tag (UTF-8 if the file is tagged 65535) unless you pass a CCSID.
- **Large files** — offsets and sizes are 8 bytes (datastream level 16, V6R1 and later).
  Writes are split into blocks the server accepts.
- **Listing** — big directories are read in pages of 128, each continuing after the last
  entry of the previous one; `EnumerateDirectoryAsync` streams the entries. `.` and `..`
  are left out. Patterns use `*` and `?`.
- **One operation at a time** — like the other connections, an `IfsConnection` runs one
  request at a time; open streams share its session. Closing the connection invalidates
  its streams (the server closes their files); a session closed with files still open is
  not pooled.
- **Errors** — server rejections throw `IfsException` (an `IOException`) with the raw
  `ReturnCode`, the `Path` and an `Error` value such as `FileNotFound`, `PathNotFound`,
  `AlreadyExists`, `AccessDenied`, `DirectoryNotEmpty` or `SharingViolation`
  (`IsNotFound`, `IsAccessDenied`, `IsInUse` group them).

---

## CL Commands, Program Calls and System APIs

`CommandConnection` (namespace `SharpSeries.Commands`) talks to the remote command host
server (QZRCSRVS, service `as-rmtcmd`, port 8475; 9475 with `Encrypt=true`). It runs CL
commands and calls programs in a server job signed on as the connection's user. It takes
the same connection string as `Db2Connection`, and its sessions are pooled the same way.

```csharp
using SharpSeries.Commands;

await using var cmd = new CommandConnection("Server=myibmi;User ID=MYUSER;Password=secret");

CommandResult result = await cmd.RunCommandAsync("CRTDTAARA DTAARA(MYLIB/MYAREA) TYPE(*CHAR) LEN(20)");
if (!result.Success)
    foreach (HostMessage m in result.Messages)
        Console.WriteLine($"{m.Id} ({m.Type}, severity {m.Severity}): {m.Text}\n{m.SecondLevelText}");
```

Each `HostMessage` has `Id`, `Type`, `Severity`, `Text`, `SecondLevelText` (help text; the
server returns it from IBM i 5.4 on), `SubstitutionData`, `MessageFile`/`MessageLibrary`
and, on newer releases, its `Key`. You can also have failures throw:

- Set `cmd.ThrowOnFailure = true`, or call `result.ThrowIfFailed()`, to get a
  `CommandException` carrying `Messages` and the last `MessageId` (for example `CPF9801`).
- `MessageOption` controls which messages come back: `All` (the default), `UpTo10` or `None`.
- `Nlv` picks the message language (`"2924"` English, the default). Set it before opening.

### Calling programs

Build parameters with `ProgramParameter` and the converters in `HostData`. The converters
handle text in a CCSID, `BINARY(2/4/8)`, `PACKED(p,s)` and `ZONED(p,s)`.

```csharp
var parameters = new[]
{
    ProgramParameter.Input(HostData.Text("ABC", 10)),       // input only
    ProgramParameter.Input(HostData.Packed(12.50m, 7, 2)),  // PACKED(7,2)
    ProgramParameter.InputOutput(HostData.Int32(1), 4),     // sent and returned
    ProgramParameter.Output(100),                           // filled by the program
    ProgramParameter.Null(),                                // null pointer
};
ProgramCallResult call = await cmd.CallProgramAsync("MYLIB", "MYPGM", parameters);
call.ThrowIfFailed();
int count = HostData.ReadInt32(call.GetOutput(2));
string name = HostData.ReadText(call.GetOutput(3), cmd.JobCcsid);
```

A call the server reports as failed (for example, a program that does not exist) returns
`Success == false` with the job log messages. Service program procedures are called through QZRUCLSP. They take at most 7
parameters, each passed by reference or by value (`ParameterPassing.ByValue`, for 4-byte
integers), and can return an integer:

```csharp
var r = await cmd.CallServiceProgramAsync("MYLIB", "MYSRVPGM", "addOne",
    [ProgramParameter.Input(HostData.Int32(41), ParameterPassing.ByValue)],
    ServiceProgramReturnFormat.Integer);
Console.WriteLine(r.ReturnValue);   // 42 (r.Errno holds errno)
```

### System APIs

The namespace `SharpSeries.SystemApi` wraps common APIs. A failed API throws
`CommandException`.

```csharp
using SharpSeries.SystemApi;

SystemValue date = await SystemValues.GetAsync(cmd, "QDATE");       // QWCRSVAL; .Text or .Integer (QDATE is CYYMMDD)
JobInfo job = await JobInfo.GetCurrentAsync(cmd);                   // QUSRJOBI JOBI0100: 123456/QUSER/QZRCSRVS

var queue = MessageQueue.ForCurrentUser(cmd);                       // or new MessageQueue(cmd, "MYLIB", "MYMSGQ")
await queue.SendInformationalAsync("Nightly run complete");         // QMHSNDM *INFO
QueuedMessage? m = await queue.ReceiveAsync(MessageSelection.Last); // QMHRCVM RCVM0200, by type or by key
if (m != null) await queue.ReceiveAsync(MessageSelection.Any, m.Key, ReceiveAction.Remove);

var space = new UserSpace(cmd, "MYLIB", "MYSPACE");
await space.CreateAsync(4096, replace: true);                       // QUSCRTUS
await space.WriteTextAsync(0, "hello");                             // QUSCHGUS
string text = await space.ReadTextAsync(0, 5);                      // QUSRTVUS
await space.DeleteAsync();                                          // QUSDLTUS
```

### Behavior Notes

- **One request at a time** — concurrent calls on one `CommandConnection` wait their
  turn. Use a connection each for parallel work.
- **Job state persists** — library list changes and other job state stay with the
  pooled server job and carry over to the next user of the session. Use `Pooling=false`
  when that matters.
- **Text CCSID** — names and API text are encoded in the server job's CCSID, which the
  server reports at connect (`cmd.JobCcsid`). Commands go as UTF-16 on IBM i 5.4 and later.
- **Protocol errors** — return codes that mean the server could not process the
  request throw `CommandException` and drop the session.

---

## Spooled Files

`SpooledFileConnection` (namespace `SharpSeries.Printing`) works with spooled files over
the network print host server (as-netprt, port 8474 or 9474 with TLS). It takes the same
connection string as `Db2Connection` (Data Source, User ID, Password, Port, Pooling,
Connection Timeout, TLS); sessions are pooled.

```csharp
using SharpSeries.Printing;

using var spool = new SpooledFileConnection(connectionString);
await spool.OpenAsync();

var files = await spool.ListAsync(new SpooledFileFilter
{
    User = "*CURRENT",          // or a user profile, or *ALL
    OutputQueue = "QPRINT",     // optional, with OutputQueueLibrary
    FormType = "*STD",          // optional
    UserData = "INVOICES"       // optional
});

foreach (var f in files)
    Console.WriteLine($"{f.Name} #{f.Number} {f.JobNumber}/{f.JobUser}/{f.JobName} " +
                      $"{f.Status} {f.Pages} page(s) {f.CreatedAt} {f.OutputQueueLibrary}/{f.OutputQueue}");

var file = files[0];
await using (Stream data = await spool.OpenReadAsync(file))   // the raw spooled data
    await data.CopyToAsync(File.Create("report.scs"));

byte[] bytes = await spool.ReadAllBytesAsync(file);
List<string> lines = SpooledFiles.ScsToLines(bytes, spool.ServerCcsid);  // *SCS to text
List<List<string>> pages = SpooledFiles.ScsToPages(bytes, spool.ServerCcsid);

await spool.HoldAsync(file);
await spool.ReleaseAsync(file);
await spool.DeleteAsync(file);
```

- The data is returned as the server holds it (*SCS, *AFPDS, *USERASCII, ...); the
  `ScsToLines`/`ScsToPages` helpers understand *SCS only: they follow new lines, form
  feeds and absolute/relative moves and drop the other controls.
- Server rejections surface as `SpooledFileException` with the return code and, when
  available, the CPF `MessageId`.

---

## Record-Level Access

`RecordFile` (namespace `SharpSeries.RecordAccess`) opens a member of a physical or
logical file over DDM (the DDM/DRDA server, port 446, or 448 with TLS) and reads and
changes records without SQL, as JTOpen's `AS400File` does. It takes the same connection
string as `Db2Connection`; the `Port` key there is the database port, so set
`RecordFile.Port` to use a DDM port other than the default.

```csharp
using SharpSeries.RecordAccess;

await using var file = new RecordFile(connectionString, "MYLIB", "CUSTOMER");  // member *FIRST
await file.OpenAsync(RecordFileAccess.ReadWrite);   // record format read through SQL (QSYS2)

for (var r = await file.ReadFirstAsync(); r != null; r = await file.ReadNextAsync())
    Console.WriteLine($"{r["ID"]} {r["NAME"]}");

Record? c = await file.ReadByKeyAsync(42);                           // key equal
Record? next = await file.ReadByKeyAsync(new object?[] { 42 }, KeySearch.After);

var n = file.NewRecord();
n["ID"] = 43; n["NAME"] = "New customer"; n["BALANCE"] = 0m;
await file.WriteAsync(n);

c = await file.ReadByKeyAsync(42);
c!["BALANCE"] = 100.25m;
await file.UpdateCurrentAsync(c);   // updates the record last read

await file.ReadByKeyAsync(43);
await file.DeleteCurrentAsync();    // deletes the record last read
```

- **Reads** — `ReadFirstAsync`, `ReadLastAsync`, `ReadNextAsync`, `ReadPreviousAsync`,
  `ReadByKeyAsync` (Equal, After, AtOrAfter, Before, AtOrBefore; give the leading key
  fields or all of them), `ReadByRecordNumberAsync`. `PositionBeforeFirstAsync` and
  `PositionAfterLastAsync` move the cursor without reading. A read past the end, or of a
  key that is not there, returns `null`.
- **Access** — `RecordFileAccess.ReadOnly` (the default) opens for input with a read
  lock; `ReadWrite` opens for input, output, update and delete, and a record read is
  locked for update until the next operation. Set `ArrivalSequence = true` before opening
  to read a keyed file in arrival order.
- **Record format** — `OpenAsync(access)` reads the fields and key fields from
  `QSYS2.SYSFILES`, `SYSCOLUMNS`, `SYSKEYS` and `SYSKEYCST` through a `Db2Connection`.
  To skip that, pass your own: `new RecordFormat("CUSTR", new[] { new RecordField("ID",
  RecordFieldType.Integer), new RecordField("NAME", RecordFieldType.Char, 30) }, new[] {
  "ID" })` and `OpenAsync(format, access)`; `RecordFormat.LoadAsync(db2Connection,
  library, file)` gives the catalog's version.
- **Values** — `Record` fields are .NET values: `string` for character and graphic
  fields (trailing blanks removed), `decimal` for packed and zoned, `short`/`int`/`long`,
  `float`/`double`, `DateTime` for DATE and TIMESTAMP, `TimeSpan` for TIME, `byte[]` for
  binary, and `null` for SQL nulls in null-capable fields. `GetValue<T>` converts.
- **Sign-on** — the user and password go in a DDM security check as JTOpen sends them:
  an encrypted password substitute (DES for QPWDLVL 0/1, SHA-1 for 2/3); the password
  itself is never sent.
- **Errors** — `RecordAccessException` with the CPF `MessageId` (`CPF4101` when the file
  is not found, for example), the DDM reply code point, or the security check code.
- **Not supported** — commitment control, record blocking, logical files with more than
  one record format, LOB/XML/DECFLOAT/DATALINK fields, records longer than 32 KB, and
  date/time fields in formats other than *ISO. Each `RecordFile` has its own DDM
  connection; there is no pooling.
- If your project also uses xUnit, `Record` is ambiguous with `Xunit.Record`; add
  `using Record = SharpSeries.RecordAccess.Record;`.

---

## iSeries Specifics

### Naming Conventions

IBM i supports two naming conventions for qualifying objects:

- **SQL Naming** (`Naming=SQL`): Uses a period separator — `SELECT * FROM SCHEMA.TABLE`
- **System Naming** (`Naming=System`): Uses a slash separator — `SELECT * FROM LIBRARY/FILE`.
  Unqualified names are resolved through the job's library list.

With SQL naming, unqualified names resolve to the schema named after your user profile,
unless you set **Default Schema**. Statements such as `SET SCHEMA` change the session, and a
pooled session keeps that change for the next user of the same connection string. Prefer
Default Schema, or set the schema back before closing.

### Server Information

`connection.ServerVersion` is the release the server reports when the connection opens,
such as `V7R5M0`. `connection.Database` is the relational database name in use.
`ChangeDatabase` throws `NotSupportedException`: an IBM i session cannot switch databases,
so open a connection with **Database** set instead. `connection.ServerJob` names the
server job serving an open connection, such as `047174/QUSER/QZDASOINIT`: use it to find
the job in `WRKACTJOB` or its job log.

### Warnings (InfoMessage)

A statement that succeeds with a warning (a positive SQLCODE other than 100, such as
SQL7905 "table created but was not journaled") raises `Db2Connection.InfoMessage`:

```csharp
connection.InfoMessage += (_, e) =>
    Console.WriteLine($"SQL{e.Warning.SqlCode} ({e.Warning.SqlState}): {e.Message}");
```

`e.Warning` carries the SQLCODE, SQLSTATE, message ID and message text. An exception the
handler throws is logged and does not fail the statement.

### EBCDIC Encoding (CCSID)

Because the IBM i stores text data natively in EBCDIC, all string conversions over the wire must account for specific character sets (CCSID).

- **SQL results** are decoded with the CCSID the server reports for each column, so no
  setting is needed. SQL statement text is sent as UTF-16.
- **Supported CCSIDs**: the single-byte EBCDIC code pages, including the national ones
  (273 Germany, 277 Denmark/Norway, 278 Finland/Sweden, 280 Italy, 284 Spain, 285 UK,
  297 France, 500, 871, 1140–1149 and others), common ASCII/ISO code pages, UTF-8 (1208)
  and UTF-16 (1200, 13488). CCSID 65535 columns are returned as `byte[]`.
- **Chinese, Japanese and Korean**: the mixed EBCDIC CCSIDs (single-byte text with
  double-byte runs between shift-out 0x0E and shift-in 0x0F) 930, 939, 5026, 5035, 1390,
  1399 (Japanese), 935, 1388 (Simplified Chinese), 937, 1371 (Traditional Chinese),
  933, 1364 (Korean); the double-byte (GRAPHIC) CCSIDs 300, 4396, 16684 (Japanese),
  837, 4933 (Simplified Chinese), 835, 4931 (Traditional Chinese), 834, 4930 (Korean)
  and their aliases (8492, 9026, 9029, 13122); and the single-byte halves 1027, 5123,
  291, 8482, 836, 13121, 13124. They use JTOpen's
  conversion tables, so text converts exactly as in IBM's Java driver (1390 has no
  JTOpen table and combines 930's single-byte and 1399's double-byte tables).
  Characters a CCSID cannot hold become its substitution character (0x3F, or 0xFEFE in
  double-byte data). The ASCII mixed CCSIDs 943, 1386 and 1363 use the nearest .NET code
  page (932, 936, 949).
- A **mixed CHAR(n)** holds n bytes, shift characters included, not n characters: `日本`
  needs CHAR(6) (`0E 4562 4566 0F`). An `InputOutput` parameter value that is too long
  loses trailing blanks, cut between characters; anything longer is rejected.
- **Not supported**: other CCSIDs without a .NET code page throw `NotSupportedException`;
  CAST such columns in the query, e.g. `CAST(NAME AS VARGRAPHIC(50) CCSID 1200)`.
- **Data queues** use the connection string's `CCSID` (default 37) for entries and keys.

### SQL Packages

By default the driver does not use SQL packages (`*SQLPKG`): statements are prepared
dynamically each time. Versions before 0.1.5 named `QGPL/QZDAPKG` on every statement.
The server can use a package only if it was created through its API (QSQPRCED). Where
`QGPL/QZDAPKG` was created by `CRTSQLPKG` or a `CRTSQLxxx` command, statements failed
with SQL0827.

With `Extended Dynamic=true`, the driver creates (or reuses) the package named by
`Package` in `Package Library` through the host server, as JTOpen does, and prepares
qualifying statements into it (see `Package Criteria`), so the server can reuse their
access plans across connections and jobs:

```text
Server=myibmi;User ID=ME;Password=...;Extended Dynamic=true;Package=MYAPP;Package Library=MYLIB
```

The package name gets four suffix characters for the connection's naming and date and
time settings, so connections with different settings never share a package. If the
package cannot be created or used (no authority, or a package made for a different
default schema), a warning is logged and the connection works without it.

### TLS

`Encrypt=true` encrypts the connection with TLS on the host servers' secure ports, found
through the Server Mapper (`as-database-s`, `as-dtaq-s`), or 9471 and 9472 if it does not
answer. The server must have a certificate assigned to the host server applications in
Digital Certificate Manager. Without one, it closes the connection during the TLS
handshake, which shows as "Received an unexpected EOF" or a similar error. The server
certificate is checked against the `Server` name and the machine's trusted roots;
`TrustServerCertificate=true` skips that check for test systems.

### Sign-on errors

A refused sign-on throws `Db2AuthenticationException` (a `DbException`, SQLSTATE `28000`).
`Reason` says why: `PasswordIncorrect`, `PasswordIncorrectNextAttemptDisables`,
`PasswordExpired`, `UserIdDisabled`, `UserIdUnknown`, `NoPassword`, `AdditionalFactorRequired`,
`ExitProgramDenied` and others; `ReturnCode` is the server's code, as JTOpen reports it.

```csharp
try { connection.Open(); }
catch (Db2AuthenticationException ex) when (ex.Reason == Db2AuthenticationFailure.PasswordExpired)
{
    // Ask the user for a new password, change it with CHGPWD, and retry.
}
```

Depending on QPWDLVL and system values, the server may report a profile that does not
exist as an incorrect password, so as not to reveal which profiles exist.

### Read-only connections

On a read-only connection (`Read Only=true`, or `SetReadOnly(true)`) each query runs
under commitment control (\*CS) and is rolled back when its reader closes, so a function
the query calls cannot keep a change: an insert into a journaled table is undone, and
one into a table that is not journaled fails with SQL7008. An SQL function runs at the
commitment control level it was created with (`SET OPTION COMMIT`), so one created with
`COMMIT = *NONE` (as from a connection without commitment control) writes regardless,
and so do external programs using native I/O. Restrict those with object authority.

### Logging

`Db2Logger` writes to the `Db2Logger.LogAction` you supply, at `Db2Logger.Level`. By
default even `Trace` leaves out SQL text (which contains parameter values) and packet
contents (which contain row data and queue entries). Set
`Db2Logger.IncludeSensitiveData = true` to include them while diagnosing a problem, and
treat the log as sensitive while it is on. Connection strings and the sign-on password
token are never logged.

---

## Samples

Four sample applications are included:

### SampleIseriesReader

A read-only sample that connects to IBM i, executes a configurable SELECT query, and prints results in a formatted table. Set the query via the `DB2_QUERY` environment variable (or `.env` file).

### SampleIseriesWriter

A read/write sample that demonstrates the full DML lifecycle:
1. **CREATE TABLE** — creates a test table
2. **INSERT** — inserts a row
3. **SELECT** — reads the row back
4. **DROP TABLE** — cleans up

### SampleDataQueueWriter

Connects to the data queue server and writes entries to a FIFO queue
(`SHARPDQ` by default) and keyed entries to a keyed queue (`SHARPKDQ` by default),
then prints both queues' attributes. Configure via `DTAQ_QUEUE`, `DTAQ_KEYED_QUEUE`,
and `DTAQ_LIBRARY`.

### SampleDataQueueReader

Drains a FIFO queue with no-wait reads, peeks and reads keyed entries by key, and
prints sender information when the queue saves it.

The samples use a `.env` file in the project directory for credentials:

```text
DB2_SYSTEM=as400.example.com
DB2_USER=MYUSER
DB2_PASSWORD=MYPASSWORD
```

To run a sample:

```bash
cd SampleIseriesWriter
dotnet run
```

---

## License

This project is licensed under the **IBM Public License Version 1.0 (IPL v1.0)**.

Portions of this software are derivative works of [JTOpen](https://github.com/IBM/JTOpen), the IBM Toolbox for Java. The original JTOpen source code is:

- Copyright (C) 2011-2012 International Business Machines Corporation and others.
- Licensed under the IBM Public License Version 1.0.

### What this means for you

| Right | Allowed? |
|------|----------|
| Use in your own applications (including commercial) | Yes |
| Modify the source code | Yes |
| Distribute modified or unmodified copies | Yes |
| Use in closed-source / proprietary applications | Yes |
| Sublicense under different terms | No — derivative works of the IPL-covered files must remain under the IPL when distributed in source form |

### IPL Compliance Summary

If you distribute this library (modified or unmodified), you must:

1. **Include a copy of the IPL license** — the `LICENSE` file in this repository, or a copy of the IBM Public License v1.0.
2. **Preserve copyright notices** — do not remove the IBM copyright attribution from source files that carry it.
3. **Preserve change notices** — files derived from JTOpen are marked as modified; do not remove these notices.
4. **If distributing in binary form only** (e.g., as a NuGet package without source), your license agreement must:
   - Disclaim all warranties and conditions on behalf of all contributors (the IPL provides no warranty — Section 5).
   - Exclude all liability for damages on behalf of all contributors (Section 6).
   - Inform recipients how to obtain the source code.

### Patent Grant

The IPL includes a reciprocal patent grant (Section 2(b)). Each contributor grants recipients a royalty-free patent license for their contributions. This grant terminates if you initiate patent litigation against any contributor alleging the software infringes your patents (Section 7). See the full license text for details.

### Source Code Availability

The complete source code for this project is available at the project repository. If you distribute binary-only copies, you must inform your licensees how to obtain the source.

### No Warranty

**This software is provided "as is" without warranty of any kind**, express or implied, including but not limited to warranties of merchantability, fitness for a particular purpose, and non-infringement. In no event shall the authors or contributors be liable for any damages arising from the use of this software.
