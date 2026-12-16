# SharpSeries

[![Build](https://github.com/jenkstom/SharpSeries/actions/workflows/nuget.yml/badge.svg?branch=master)](https://github.com/jenkstom/SharpSeries/actions/workflows/nuget.yml)
[![NuGet](https://img.shields.io/nuget/v/SharpSeries?label=NuGet)](https://www.nuget.org/packages/SharpSeries)
[![License: IPL-1.0](https://img.shields.io/badge/License-IPL--1.0-blue.svg)](LICENSE)

**A pure C# ADO.NET data provider and data queue client for IBM i (AS/400, System i).**

SharpSeries speaks the IBM i database host server protocol (the one JTOpen and IBM i Access use, not DRDA) directly in managed C# — no proprietary IBM client libraries, no native dependencies, no client access licenses required. It works on any platform .NET runs on. It also speaks the native Data Queue Host Server protocol, so you can read, write, and peek `*DTAQ` entries (FIFO, LIFO, and keyed queues) from the same package.

## Features

- **Pure managed C#** — no IBM client software or native dependencies
- **Full ADO.NET implementation** — `DbConnection`, `DbCommand`, `DbDataReader`, `DbTransaction`, `DbParameter`
- **Host server protocol** — talks to the IBM i database host server (QZDASOINIT) directly, with sign-on, server-side cancel and the server mapper
- **IBM i data queues** — create, clear and delete `*DTAQ` objects; write, read (destructive), and peek entries, including keyed queues with EQ/NE/GT/GE/LT/LE key search and sender information
- **CL commands, program calls and system APIs** — run CL commands and call programs and service program procedures over the remote command host server, with job log messages, typed parameter converters, and wrappers for system values, job information, message queues and user spaces
- **IBM i IFS files** — read, write, stream (seekable, 8-byte offsets), list, rename and delete integrated file system files and directories, with CCSID tagging, over the file host server
- **Spooled files** — list, read (raw or as text lines from *SCS), hold, release and delete spooled files over the network print server
- **Record-level access** — open a physical or logical file member over DDM and read (sequentially, by key or by record number), write, update and delete records
- **Server-side parameter binding** — `?` markers bound on the server, with output, input/output and return-value parameters for stored procedures
- **Stored procedure result sets** — every result set a procedure returns, read with `NextResult()`
- **Named parameters** — `@name` / `:name` markers bound by name, as well as positional `?`
- **Batches** — `DbBatch` support; runs of the same INSERT are sent as one blocked multi-row insert
- **Prepared statements** — `Prepare()` keeps the statement on the server, so each later run is one round trip
- **Detailed errors** — `Db2Exception` with SQLSTATE, SQLCODE, message ID and the server's message text
- **All the data types** — including BLOB, CLOB, DBCLOB and XML (inline or through locators) and DECIMAL/DECFLOAT values beyond .NET `decimal` (`Db2Decimal`)
- **Sign-on at every password level** — DES, SHA-1 and SHA-512 (QPWDLVL 4) password substitutes, multi-factor codes, and `Db2AuthenticationException` saying why a sign-on failed
- **TLS** — encrypted connections on the host servers' secure ports
- **Connection pooling** — built-in connection pool for high-throughput workloads, with minimum size, lifetime, idle timeout, `ClearPool` and TCP keep-alive; sessions whose state a statement changed are not reused
- **Data compression** — the server's run-length compression of replies, on by default
- **Savepoints and warnings** — `Save` / `Rollback(name)` / `Release`, and SQL warnings through `InfoMessage`
- **Extended dynamic** — optional SQL package support, as in JTOpen
- **DataAdapter, CommandBuilder and GetSchema** — `Db2DataAdapter` with generated INSERT/UPDATE/DELETE, `DeriveParameters`, and schema collections from the QSYS2 catalog
- **TransactionScope** — connections enlist in the ambient transaction (single-phase)
- **Transaction support** — explicit commit/rollback; outside a transaction each statement takes effect at once (`*NONE`), without disturbing open readers
- **EBCDIC/CCSID support** — configurable character set conversion for international IBM i systems, including the mixed and double-byte Chinese, Japanese and Korean CCSIDs (930, 939, 1399, 935, 937, 933, ...)
- **SQL & System naming** — supports both `SCHEMA.TABLE` and `LIBRARY/FILE` naming conventions
- **Async & sync APIs** — full `async/await` support alongside synchronous methods

## Quick Start

### Install the NuGet package

```bash
dotnet add package SharpSeries
```

### Connect and query

```csharp
using SharpSeries.Data;

string connString = "Server=10.0.0.5;User ID=myuser;Password=mypass;";

using var connection = new Db2Connection(connString);
await connection.OpenAsync();

using var command = connection.CreateCommand();
command.CommandText = "SELECT * FROM QSYS2.SYSTABLES FETCH FIRST 10 ROWS ONLY";

using var reader = await command.ExecuteReaderAsync();
while (await reader.ReadAsync())
{
    Console.WriteLine(reader["TABLE_NAME"]);
}
```

### ExecuteNonQuery — INSERT, UPDATE, DELETE

```csharp
using var cmd = connection.CreateCommand();
cmd.CommandText = "UPDATE MYLIB.CUSTOMERS SET STATUS = ? WHERE ID = ?";
cmd.Parameters.Add(new Db2Parameter { Value = "ACTIVE" });
cmd.Parameters.Add(new Db2Parameter { Value = 123 });
int rows = cmd.ExecuteNonQuery();
```

### Transactions

```csharp
using var tx = connection.BeginTransaction();
try
{
    using var cmd1 = connection.CreateCommand();
    cmd1.Transaction = tx;
    cmd1.CommandText = "INSERT INTO MYLIB.ORDERS (ITEM) VALUES ('Widget')";
    cmd1.ExecuteNonQuery();

    using var cmd2 = connection.CreateCommand();
    cmd2.Transaction = tx;
    cmd2.CommandText = "UPDATE MYLIB.INVENTORY SET QTY = QTY - 1 WHERE ITEM = 'Widget'";
    cmd2.ExecuteNonQuery();

    tx.Commit();
}
catch
{
    tx.Rollback();
    throw;
}
```

## Data Queues

Read, write, and peek IBM i data queues (`*DTAQ` objects) over the native data queue host server (QZHQSSRV). The same connection string keys as `Db2Connection` are used:

```csharp
using SharpSeries.DataQueues;

using var connection = new DataQueueConnection("Server=10.0.0.5;User ID=myuser;Password=mypass;");
await connection.OpenAsync();

var queue = new DataQueue(connection, "ORDERQ", library: "APPLIB");

// Write an entry (string is encoded with the connection CCSID, or pass raw bytes)
await queue.WriteAsync("Hello from SharpSeries");

// Read the oldest entry: 0 = no wait, N = wait up to N seconds, -1 = wait forever
DataQueueEntry? entry = await queue.ReadAsync(waitSeconds: 30);
Console.WriteLine(entry?.GetString(37));

// Peek without consuming, and inspect queue attributes
DataQueueEntry? peeked = await queue.PeekAsync();
DataQueueAttributes attrs = await queue.GetAttributesAsync();
```

Keyed queues address entries by key with a comparison operator:

```csharp
var keyed = new KeyedDataQueue(connection, "ORDERQ", "APPLIB");
await keyed.WriteAsync(key: "CUST0042", data: orderPayload);
KeyedDataQueueEntry? e = await keyed.ReadAsync("CUST0042", KeySearchType.Equal, waitSeconds: 10);
```

Queues can be created, cleared and deleted from code (`CreateAsync`, `ClearAsync`, `DeleteAsync`), and every operation has a synchronous form. A read with a wait time holds the connection's server session until an entry arrives or the wait expires, so give concurrent long-waiting consumers their own `DataQueueConnection`.

## Connection Strings

| Parameter   | Description                                      | Default          |
|-------------|--------------------------------------------------|------------------|
| **Server**  | Hostname or IP of the IBM i system               | *(required)*     |
| **User ID** | IBM i user profile                               | *(required)*     |
| **Password**| IBM i password                                   | *(required)*     |
| **Port**    | Host server port; empty asks the server mapper   | *(empty)*        |
| **Database**| RDB name, e.g. an independent ASP's database     | *(system RDB)*   |
| **Naming**  | `SQL` (schema.table) or `System` (library/file)  | `SQL`            |
| **Default Schema** | Schema for unqualified names              | *(server default)* |
| **Libraries**      | Library list for the job (`A,*LIBL,B`)    | *(none)* |
| **CCSID**   | Data queue text encoding (SQL needs none)        | `37` (US English)|
| **Read Only** | `true` to prevent write operations              | `false`          |
| **Encrypt** | `true` for TLS (ports 9471/9472)                 | `false`          |
| **LOB Threshold** | LOB bytes sent inline with a row           | `15728640`       |
| **Extended Dynamic** | Use an SQL package (`Package`, `Package Library`) | `false` |
| **Min Pool Size** / **Connection Lifetime** | Pool minimum and session lifetime (s) | `0` / `0` |
| **Data Compression** | RLE-compressed replies                   | `true`           |

The [User Guide](USERGUIDE.md#connection-strings) lists every key, including pooling,
timeouts, `TrustServerCertificate` and `Cancel Ends Job`.

```text
Server=192.168.1.100;User ID=MYUSER;Password=MYPASS;Naming=SQL;
```

## Architecture

```
SharpSeries/
├── Data/              # ADO.NET provider implementation
│   ├── Db2Connection
│   ├── Db2Command
│   ├── Db2DataReader
│   ├── Db2Parameter
│   ├── Db2Transaction
│   └── Db2ProviderFactory
├── DataQueues/        # IBM i data queue API (FIFO/LIFO/keyed)
│   ├── DataQueueConnection
│   ├── DataQueue / KeyedDataQueue
│   └── DataQueueEntry / DataQueueAttributes
├── Printing/          # Spooled files over the network print server
│   ├── SpooledFileConnection
│   └── SpooledFiles (*SCS to text)
├── RecordAccess/      # Record-level access over DDM
│   ├── RecordFile
│   └── Record / RecordFormat / RecordField
├── HostServer/        # Host server wire protocols
│   ├── HostServerSessionBase (shared sign-on/mapper)
│   ├── HostServerConnectionManager (SQL)
│   ├── DataQueueConnectionManager (data queues)
│   ├── QueryExecutor
│   └── DataQueueExecutor
├── Network/           # Network stream handling
├── Security/          # DES password encryption
├── Encoding/          # CCSID/EBCDIC conversion
├── Types/             # Db2 type converters (DateTime, Decimal, DECFLOAT, Db2Decimal)
├── Pool/              # Connection pooling
└── Logging/           # Built-in diagnostics logger
```

## Logging

SharpSeries includes a built-in logger for diagnostics:

```csharp
using SharpSeries.Logging;

Db2Logger.Level = Db2LogLevel.Trace;
Db2Logger.LogAction = (level, message) => Console.WriteLine($"[{level}] {message}");
```

## Requirements

- **.NET 10 or .NET 8**, or anything that runs **.NET Standard 2.0** (.NET Framework 4.6.2+, Mono, Unity). The .NET Standard build lacks `Db2Batch`, `DateOnly`/`TimeOnly` and TCP keep-alive timing: see the User Guide.
- **IBM i** system with its host servers reachable. Each host server connection asks the server mapper (449) for its port unless `Port` is set, then connects to that server:

  | Feature | Server | Port (TLS) |
  | --- | --- | --- |
  | SQL (`Db2Connection`) | as-database | 8471 (9471) |
  | Data queues | as-dtaq | 8472 (9472) |
  | IFS | as-file | 8473 (9473) |
  | Spooled files | as-netprt | 8474 (9474) |
  | Commands, program calls, system APIs | as-rmtcmd | 8475 (9475) |
  | Record-level access | DDM | 446 (448) |

  A firewall or proxy that accepts a port without forwarding it shows up as an `IOException` saying the server closed the connection before its first reply.

## Documentation

See the [User Guide](USERGUIDE.md) for detailed documentation on connection strings, transactions, naming conventions, CCSID configuration, and more.

## Samples

Four sample applications are included:

- **SampleIseriesReader** — connects and runs a configurable SELECT query
- **SampleIseriesWriter** — demonstrates CREATE TABLE → INSERT → SELECT → DROP TABLE
- **SampleDataQueueWriter** — writes entries to a FIFO and a keyed data queue
- **SampleDataQueueReader** — reads and peeks entries, showing sender information and attributes

`SharpSeries.LiveTests` checks the driver against a real IBM i (parameters, LOBs, errors,
pooling, cancel, TLS, packages, data queues); see its [README](SharpSeries.LiveTests/README.md).

Both pairs use a `.env` file for credentials:

```text
DB2_SYSTEM=as400.example.com
DB2_USER=MYUSER
DB2_PASSWORD=MYPASSWORD
```

The data queue samples additionally read `DTAQ_QUEUE`, `DTAQ_KEYED_QUEUE`, and `DTAQ_LIBRARY`.

## Building from Source

```bash
git clone https://github.com/jenkstom/SharpSeries.git
cd SharpSeries
dotnet build
dotnet test
```

## License

This project is licensed under the [IBM Public License Version 1.0](LICENSE).

Portions of this software are derivative works of [JTOpen](https://github.com/IBM/JTOpen), the IBM Toolbox for Java.
