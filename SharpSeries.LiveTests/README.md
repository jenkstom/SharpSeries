# Live tests

Checks SharpSeries against a real IBM i: parameter binding, output parameters, error
details, large decimals, LOBs, schema information, pooling, cancelling, read-only
connections, extended dynamic, TLS, data queues, spooled files and record-level
access. The unit tests in
`SharpSeries.Tests` cover the protocol with a fake server; these cover what only a
real server can show.

They are a console program, not a test project, so `dotnet test` and CI never run them.

## Running

Set the connection details in the environment (or in a `.env` file passed with `--env`):

| Variable | Meaning |
| --- | --- |
| `DB2_SYSTEM` | Host name or address of the IBM i |
| `DB2_USER`, `DB2_PASSWORD` | A user profile that may create objects in the library |
| `DB2_LIBRARY` | A library the checks may create and drop `SSLT*` objects in |

```bash
dotnet run --project SharpSeries.LiveTests -- --env path/to/.env
```

Name checks to run only those (`params lobs`), or `--list` to see them. The program
prints PASS, FAIL or SKIP for each and exits with the number of failures. A check that
needs something the server does not offer (a TLS certificate, or a host server port
that cannot be reached) reports SKIP with the reason. A host server that accepts the
connection and then drops it is a FAIL, not a SKIP: run the checks against the IBM i
itself, not through a proxy or firewall that forwards only some ports (the database
server alone needs 449, 8471 and 8476; the other checks need 446, 8472, 8473, 8474
and 8475 too). Objects it creates are dropped at the end.

`SS_TRACE=1` logs every request and reply.
