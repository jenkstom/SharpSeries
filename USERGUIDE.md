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
9. [iSeries Specifics](#iseries-specifics)
10. [Samples](#samples)
11. [License](#license)

---

## Installation

Currently, the driver is available as a local project reference. To use it in your .NET application, add a reference to the `SharpSeries.csproj` file:

```bash
dotnet add reference /path/to/SharpSeries/SharpSeries.csproj
```

Ensure your project is targeting a compatible framework (the library targets `net10.0`).

---

## Connection Strings

The `Db2Connection` uses standard ADO.NET connection strings. The following parameters are supported:

| Parameter | Description | Default |
|-----------|-------------|---------|
| **Server** | The hostname or IP address of the IBM i system | (required) |
| **Port** | Host server port to connect to directly (the database server is usually 8471). When empty, the driver asks the IBM i Server Mapper on port 449, which is the usual choice. | (empty) |
| **Database** | Relational database (RDB) name, such as an independent ASP's database. Empty uses the system database. A name the server does not know fails Open. `Db2Connection.Database` reports the RDB actually in use. | (empty) |
| **Default Schema** | Schema for unqualified names. Empty leaves the server default: the user profile's name with SQL naming, the library list with system naming. Upper-cased unless delimited, which the connection string needs in single quotes: `Default Schema='"MyLib"'`. | (empty) |
| **User ID** | Your IBM i user profile | (required) |
| **Password** | Your IBM i password | (required) |
| **Naming** | Naming convention: `SQL` (schema.table) or `System` (library/file) | `SQL` |
| **CCSID** | Character set for data queue entries and keys. SQL ignores it: each result column carries its own CCSID. | `37` (US English) |
| **Read Only** | Set to `true` to open the connection in read-only mode. `ExecuteNonQuery` is refused, and `ExecuteReader` / `ExecuteScalar` accept only a single SELECT, VALUES or WITH query with no data-change table reference (`FINAL TABLE (INSERT ...)`). CALL is refused. The driver cannot see side effects inside functions a query calls; use object authority on the server for those. | `false` |
| **Pooling** | Reuse signed-on sessions. With `false`, every `Open` signs on and every `Close` signs off. | `true` |
| **Max Pool Size** | Most sessions open at once for this connection string, in use or idle. `Open` waits for one to come free. | `100` |
| **Connection Timeout** | Seconds `Open` may take, covering both the wait for a pooled session and signing on. `0` waits indefinitely. Throws `TimeoutException`. | `30` |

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
  closed after 5 minutes.
- **One owner at a time.** A connection supports one operation at a time. A second
  thread using the same connection while a request is outstanding gets an
  `InvalidOperationException` ("busy") instead of someone else's reply. Use one
  connection per thread.
- **Readers belong to their connection.** After the connection closes, its readers stop
  working: `Read()` throws.

---

## Executing Commands

### ExecuteNonQuery — INSERT, UPDATE, DELETE, DDL

```csharp
using var command = connection.CreateCommand();
command.CommandText = "UPDATE MYLIB.CUSTOMERS SET STATUS = 'ACTIVE' WHERE ID = 123";

int rowsAffected = command.ExecuteNonQuery();
Console.WriteLine($"{rowsAffected} rows updated.");
```

### ExecuteScalar — Return a Single Value

```csharp
using var command = connection.CreateCommand();
command.CommandText = "SELECT COUNT(*) FROM MYLIB.CUSTOMERS";

object result = command.ExecuteScalar();
Console.WriteLine($"Total customers: {result}");
```

### Timeouts and Cancelling

`CommandTimeout` (seconds, default 30, `0` for none) limits how long `ExecuteNonQuery`,
`ExecuteScalar` and `ExecuteReader` (up to the first block of rows) may run. When it
expires the driver asks the server to cancel the statement, as JTOpen does, over a short
second connection that names the server job running it. The statement ends with
SQL0952, the command throws `TimeoutException`, and the connection stays usable.

`Cancel()` (from another thread) and cancelling the token of an `...Async` call do the
same; the command then throws the server's error, or `OperationCanceledException` for a
token. Work the server cannot interrupt, such as a CL command run through
`QSYS2.QCMDEXC`, is waited for 10 more seconds. After that the driver gives up on the
session, closes the connection's session rather than pooling it, and throws.

Statements are prepared by the server each time they run. `Prepare()` only checks that the
connection is open and the parameters match the markers.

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
`decimal`, an `InvalidDataException` for malformed data, and a `NotSupportedException`
(naming a CAST that works) for types it cannot read.

| Db2 type | .NET type | Notes |
|----------|-----------|-------|
| CHAR, VARCHAR, GRAPHIC, VARGRAPHIC | `string` | CHAR and GRAPHIC are right-trimmed of padding blanks; VARCHAR values are returned exactly as stored. |
| CHAR / VARCHAR FOR BIT DATA, BINARY, VARBINARY, ROWID | `byte[]` | |
| SMALLINT, INTEGER, BIGINT | `short`, `int`, `long` | |
| REAL, DOUBLE | `float`, `double` | |
| DECIMAL, NUMERIC, DECFLOAT | `decimal` | Exact. Values beyond 28-29 significant digits throw `OverflowException`; CAST them to VARCHAR in the query. |
| DATE, TIMESTAMP | `DateTime` | TIMESTAMP fractions beyond 7 digits are truncated to .NET's 100 ns resolution. |
| TIME | `TimeSpan` | |
| BOOLEAN | `bool` | |
| BLOB, CLOB, DBCLOB, XML | (not supported) | Throws `NotSupportedException`. CAST them, e.g. `CAST(NOTES AS VARCHAR(32000))`. |

When it signs on, the connection asks the server for ISO dates and times, so results
never depend on the job's date format, which may otherwise be a two-digit-year `*MDY`. It
also asks for the super extended data formats and declares BOOLEAN support, as JTOpen does.

### Column Metadata and DataTable

`GetName`, `GetOrdinal` (exact match first, then case-insensitive), `GetDataTypeName` and
`GetFieldType` describe each column. `GetSchemaTable()` returns the standard schema table:
column name, ordinal, size (characters for strings, bytes for binary), precision and scale
for decimal types, .NET type, nullability, and the Db2 type name and CCSID. That makes
`DataTable.Load(reader)` and `GetColumnSchema()` work. The server does not report base
tables or keys for a query, so those columns are empty.

```csharp
var table = new DataTable();
table.Load(command.ExecuteReader());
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

---

## Auto-Commit Behavior

When `ExecuteNonQuery` is called **without** an explicit transaction, the driver automatically commits after each successful statement. If a statement fails, the driver rolls back before throwing. This means:

- **INSERT / UPDATE / DELETE** — auto-committed immediately after execution.
- **DDL (CREATE TABLE, DROP TABLE, etc.)** — auto-committed immediately after execution.
- **Failed statements** — rolled back automatically; no uncommitted state is left on the connection.

When an explicit transaction is started via `BeginTransaction()`, auto-commit is **not** applied: statements are neither committed after success nor rolled back after failure. You must call `Commit()` or `Rollback()` explicitly. Closing a data reader inside a transaction closes its cursor without committing.

---

## IBM i Data Queues

Besides SQL, SharpSeries speaks the native IBM i **Data Queue Host Server** protocol
(QZHQSSRV, service `as-dtaq`, typically port 8474). Data queues (`*DTAQ` objects) are the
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

### Behavior Notes

- **Queues must exist first** — create them with the `CRTDTAQ` command; the driver only
  reads, writes, and peeks entries.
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
so open a connection with **Database** set instead.

### EBCDIC Encoding (CCSID)

Because the IBM i stores text data natively in EBCDIC, all string conversions over the wire must account for specific character sets (CCSID).

- **SQL results** are decoded with the CCSID the server reports for each column, so no
  setting is needed. SQL statement text is sent as UTF-16.
- **Supported CCSIDs**: the single-byte EBCDIC code pages, including the national ones
  (273 Germany, 277 Denmark/Norway, 278 Finland/Sweden, 280 Italy, 284 Spain, 285 UK,
  297 France, 500, 871, 1140–1149 and others), common ASCII/ISO code pages, UTF-8 (1208)
  and UTF-16 (1200, 13488). CCSID 65535 columns are returned as `byte[]`.
- **Not supported**: the mixed and double-byte CJK CCSIDs (930, 935, 937, 939, 1390,
  1399, ...), which have no .NET encoding. Such columns throw `NotSupportedException`;
  CAST them in the query, e.g. `CAST(NAME AS VARGRAPHIC(50) CCSID 1200)`.
- **Data queues** use the connection string's `CCSID` (default 37) for entries and keys.

### SQL Packages

The driver does not use SQL packages (`*SQLPKG`): statements are prepared dynamically
each time, and no request names a package. Earlier versions named `QGPL/QZDAPKG` on every
statement; on systems where that package existed, created by `CRTSQLPKG` rather than by
the host server, some queries failed to open with SQL0827. Extended dynamic support
(package caching, as JTOpen's `extended dynamic` property offers) is not implemented.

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
