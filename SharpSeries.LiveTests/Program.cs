// Checks SharpSeries against a real IBM i. See README.md.
using System.Data;
using System.Data.Common;
using System.Numerics;
using SharpSeries.Commands;
using SharpSeries.Data;
using SharpSeries.DataQueues;
using SharpSeries.Ifs;
using SharpSeries.Logging;
using SharpSeries.SystemApi;
using SharpSeries.Printing;
using SharpSeries.RecordAccess;
using SharpSeries.Types;

var argList = args.ToList();
int envAt = argList.IndexOf("--env");
if (envAt >= 0)
{
    if (envAt + 1 >= argList.Count) { Console.Error.WriteLine("--env needs a file name."); return 2; }
    foreach (var line in File.ReadAllLines(argList[envAt + 1]))
    {
        if (string.IsNullOrWhiteSpace(line) || line.TrimStart().StartsWith('#')) continue;
        var parts = line.Split('=', 2);
        if (parts.Length == 2) Environment.SetEnvironmentVariable(parts[0].Trim(), parts[1].Trim());
    }
    argList.RemoveRange(envAt, 2);
}

string? Env(string name) => Environment.GetEnvironmentVariable(name) is { Length: > 0 } v ? v : null;
string system = Env("DB2_SYSTEM") ?? "", user = Env("DB2_USER") ?? "", password = Env("DB2_PASSWORD") ?? "";
string lib = (Env("DB2_LIBRARY") ?? "").ToUpperInvariant();

bool trace = Env("SS_TRACE") == "1";
Db2Logger.Level = trace ? Db2LogLevel.Trace : Db2LogLevel.Warn;
Db2Logger.LogAction = (level, message) => Console.WriteLine($"    [{level}] {message}");

string Cs(string extra = "") => $"Server={system};User ID={user};Password={password};{extra}";

Db2Connection Open(string extra = "")
{
    var c = new Db2Connection(Cs(extra));
    c.Open();
    return c;
}

int Exec(DbConnection c, string sql, params object?[] values)
{
    using var cmd = c.CreateCommand();
    cmd.CommandText = sql;
    foreach (var v in values) cmd.Parameters.Add(new Db2Parameter { Value = v ?? DBNull.Value });
    return cmd.ExecuteNonQuery();
}

object? Scalar(DbConnection c, string sql, params object?[] values)
{
    using var cmd = c.CreateCommand();
    cmd.CommandText = sql;
    foreach (var v in values) cmd.Parameters.Add(new Db2Parameter { Value = v ?? DBNull.Value });
    return cmd.ExecuteScalar();
}

void TryExec(DbConnection c, string sql)
{
    try { Exec(c, sql); } catch (Exception ex) when (ex is Db2Exception or TimeoutException) { }
}

void Check(bool condition, string what)
{
    if (!condition) throw new CheckFailed(what);
}

void Equal<T>(T expected, T actual, string what)
{
    if (!EqualityComparer<T>.Default.Equals(expected, actual))
        throw new CheckFailed($"{what}: expected <{expected}>, got <{actual}>");
}

var checks = new List<(string Name, string About, Action Run)>();
void Add(string name, string about, Action run) => checks.Add((name, about, run));

// ---------------------------------------------------------------------------

Add("signon", "an unknown user profile fails with a typed authentication error", () =>
{
    // A profile that does not exist: nothing can be locked out by trying it.
    using var c = new Db2Connection($"Server={system};User ID=SSLTNOUSR;Password=Wrong123;Pooling=false");
    try
    {
        c.Open();
        throw new CheckFailed("signed on as a profile that does not exist");
    }
    catch (Db2AuthenticationException ex)
    {
        Console.WriteLine($"    {ex.Reason}: {ex.Message}");
        Check(ex.Reason is Db2AuthenticationFailure.UserIdUnknown or Db2AuthenticationFailure.PasswordIncorrect, $"reason {ex.Reason}");
        Equal("28000", ex.SqlState, "SQLSTATE");
    }
});

Add("connect", "signs on, reports the release, reads many rows across fetch blocks", () =>
{
    using var c = Open();
    Console.WriteLine($"    server version {c.ServerVersion}");
    long expected = Convert.ToInt64(Scalar(c, "SELECT COUNT(*) FROM QSYS2.SYSCOLUMNS WHERE TABLE_SCHEMA = 'QSYS2'"));
    using var cmd = c.CreateCommand();
    cmd.CommandText = "SELECT TABLE_NAME, COLUMN_NAME FROM QSYS2.SYSCOLUMNS WHERE TABLE_SCHEMA = 'QSYS2'";
    using var r = cmd.ExecuteReader();
    long rows = 0;
    while (r.Read()) rows++;
    Equal(expected, rows, "rows read");
});

Add("params", "binds values of every common type on the server", () =>
{
    using var c = Open();
    TryExec(c, $"DROP TABLE {lib}.SSLT_P");
    Exec(c, $@"CREATE TABLE {lib}.SSLT_P (ID INT, NAME VARCHAR(60), AMT DECIMAL(11, 2), D DATE, TS TIMESTAMP,
               B BOOLEAN, S SMALLINT, C1 CHAR(1), BIN VARBINARY(10), BIG BIGINT, F DOUBLE, N VARCHAR(10), G CHAR(36))");
    string name = "O'Brien \"q\" ; DROP TABLE X -- ?";
    var ts = new DateTime(2026, 12, 14, 15, 16, 17, 123).AddTicks(4560);
    var guid = Guid.NewGuid();
    int n = Exec(c, $"INSERT INTO {lib}.SSLT_P VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        1, name, 1234.56m, new DateOnly(2026, 2, 28), ts, true, (short)-7, "Y", new byte[] { 1, 2, 255 }, long.MaxValue, 1.5e300, null, guid);
    Equal(1, n, "rows inserted");

    using var cmd = c.CreateCommand();
    cmd.CommandText = $"SELECT * FROM {lib}.SSLT_P WHERE NAME = ? AND AMT = ? AND B = ?";
    cmd.Parameters.Add(new Db2Parameter { Value = name });
    cmd.Parameters.Add(new Db2Parameter { Value = 1234.56m });
    cmd.Parameters.Add(new Db2Parameter { Value = true });
    using var r = cmd.ExecuteReader();
    Check(r.Read(), "the row is found by its bound values");
    Equal(name, r.GetString(1), "NAME");
    Equal(1234.56m, r.GetDecimal(2), "AMT");
    Equal(new DateTime(2026, 2, 28), r.GetDateTime(3), "D");
    Equal(ts, r.GetDateTime(4), "TS");
    Equal(true, r.GetBoolean(5), "B");
    Equal((short)-7, r.GetInt16(6), "S");
    Equal("Y", r.GetString(7), "C1");
    Equal("0102FF", Convert.ToHexString((byte[])r.GetValue(8)), "BIN");
    Equal(long.MaxValue, r.GetInt64(9), "BIG");
    Equal(1.5e300, r.GetDouble(10), "F");
    Check(r.IsDBNull(11), "N is null");
    Equal(guid.ToString(), r.GetString(12), "G");

    // A bool into SMALLINT and CHAR(1) columns.
    Exec(c, $"UPDATE {lib}.SSLT_P SET S = ?, C1 = ?", true, false);
    Equal("1|0", $"{Scalar(c, $"SELECT S FROM {lib}.SSLT_P")}|{Scalar(c, $"SELECT C1 FROM {lib}.SSLT_P")}", "bool into SMALLINT and CHAR(1)");

    // Null typed by DbType in a WHERE clause.
    using var nul = c.CreateCommand();
    nul.CommandText = $"SELECT COUNT(*) FROM {lib}.SSLT_P WHERE N IS NOT DISTINCT FROM ?";
    nul.Parameters.Add(new Db2Parameter { Value = DBNull.Value, DbType = DbType.String });
    Equal(1, Convert.ToInt32(nul.ExecuteScalar()), "null parameter matches a null column");
});

Add("outparams", "calls a procedure with OUT and INOUT parameters and a RETURN value", () =>
{
    using var c = Open();
    Exec(c, $@"CREATE OR REPLACE PROCEDURE {lib}.SSLT_PROC (IN A INT, OUT B VARCHAR(20), INOUT C DECIMAL(9, 2))
               LANGUAGE SQL BEGIN SET B = 'got ' CONCAT VARCHAR(A); SET C = C * 2; RETURN 7; END");
    using var cmd = c.CreateCommand();
    cmd.CommandType = CommandType.StoredProcedure;
    cmd.CommandText = $"{lib}.SSLT_PROC";
    var ret = new Db2Parameter { Direction = ParameterDirection.ReturnValue };
    var a = new Db2Parameter { Value = 42 };
    var b = new Db2Parameter { Direction = ParameterDirection.Output, DbType = DbType.String, Size = 20 };
    var cc = new Db2Parameter { Direction = ParameterDirection.InputOutput, Value = 10.25m };
    cmd.Parameters.Add(ret); cmd.Parameters.Add(a); cmd.Parameters.Add(b); cmd.Parameters.Add(cc);
    cmd.ExecuteNonQuery();
    Equal("got 42", b.Value as string, "OUT B");
    Equal(20.50m, Convert.ToDecimal(cc.Value), "INOUT C");
    Equal(7, Convert.ToInt32(ret.Value), "RETURN value");
});

Add("errors", "reports SQLSTATE, SQLCODE, message ID and text", () =>
{
    using var c = Open();
    try
    {
        Scalar(c, $"SELECT * FROM {lib}.SSLT_NOSUCH");
        throw new CheckFailed("no error");
    }
    catch (Db2Exception ex)
    {
        Console.WriteLine($"    {ex.Message}");
        Equal("42704", ex.SqlState, "SQLSTATE");
        Equal(-204, ex.SqlCode, "SQLCODE");
        Equal("SQL0204", ex.MessageId, "message ID");
        Check(ex.Message.Contains("SSLT_NOSUCH"), "the message names the object");
    }
    // The session is still usable afterwards.
    Equal(1, Convert.ToInt32(Scalar(c, "VALUES 1")), "next statement");

    try { Exec(c, $"INSERT INTO {lib}.SSLT_NOSUCH VALUES (?)", 1); throw new CheckFailed("no error"); }
    catch (Db2Exception ex) { Equal("42704", ex.SqlState, "SQLSTATE of a bound statement"); }
});

Add("decimals", "reads DECIMAL(31) and DECFLOAT(34) values beyond .NET decimal", () =>
{
    using var c = Open();
    using var cmd = c.CreateCommand();
    cmd.CommandText = @"VALUES (CAST('9999999999999999999999999999999' AS DECIMAL(31, 0)),
                                CAST('0.123456789012345678901234567891' AS DECIMAL(31, 30)),
                                CAST('-1.5E+300' AS DECFLOAT(34)),
                                CAST('NaN' AS DECFLOAT(34)),
                                CAST('-Infinity' AS DECFLOAT(16)),
                                CAST(12.345 AS DECIMAL(31, 3)),
                                CAST(12.5 AS NUMERIC(31, 1)))";
    using var r = cmd.ExecuteReader();
    Check(r.Read(), "a row");
    Equal(new string('9', 31), r.GetFieldValue<Db2Decimal>(0).ToString(), "DECIMAL(31) exact");
    Equal(BigInteger.Parse(new string('9', 31)), r.GetFieldValue<BigInteger>(0), "as BigInteger");
    Equal(new string('9', 31), r.GetString(0), "GetString");
    try { r.GetValue(0); throw new CheckFailed("GetValue did not overflow"); }
    catch (OverflowException ex) { Check(ex.Message.Contains("Db2Decimal"), "overflow message points to Db2Decimal"); }
    Equal(0.1234567890123456789012345679m, r.GetDecimal(1), "30 decimal places round to decimal");
    Equal("0.123456789012345678901234567891", r.GetString(1), "exact text");
    Equal(-1.5e300, r.GetDouble(2), "DECFLOAT as double");
    Check(r.GetFieldValue<Db2Decimal>(3).IsNaN, "NaN");
    Check(double.IsNaN(r.GetDouble(3)), "NaN as double");
    Check(r.GetFieldValue<Db2Decimal>(4) is { IsInfinity: true, IsNegative: true }, "-Infinity");
    Equal(12.345m, r.GetDecimal(5), "small DECIMAL(31) as decimal");
    Equal(12.5m, r.GetDecimal(6), "zoned NUMERIC(31)");
});

Add("lobs", "writes and reads BLOB, CLOB, DBCLOB and XML, inline and through locators", () =>
{
    using var c = Open();
    TryExec(c, $"DROP TABLE {lib}.SSLT_LOB");
    Exec(c, $"CREATE TABLE {lib}.SSLT_LOB (ID INT, B BLOB(1M), C CLOB(1M), D DBCLOB(100K) CCSID 1200, X XML)");
    var blob = new byte[50_000];
    new Random(1).NextBytes(blob);
    string clob = string.Concat(Enumerable.Repeat("Lorem ipsum dolor sit amet, ", 1000));
    string dbclob = string.Concat(Enumerable.Repeat("日本語テキスト ", 3000));
    string xml = "<doc><a>1</a><b>é</b></doc>";
    Exec(c, $"INSERT INTO {lib}.SSLT_LOB VALUES (1, ?, ?, ?, XMLPARSE(DOCUMENT CAST(? AS CLOB(1M))))", blob, clob, dbclob, xml);
    Exec(c, $"INSERT INTO {lib}.SSLT_LOB VALUES (2, ?, ?, ?, NULL)", new byte[] { 9 }, "short", "短い");

    foreach (var threshold in new[] { "", "LOB Threshold=1000" })
    {
        using var c2 = Open(threshold);
        using var cmd = c2.CreateCommand();
        cmd.CommandText = $"SELECT B, C, D, X FROM {lib}.SSLT_LOB ORDER BY ID";
        using var r = cmd.ExecuteReader();
        string how = threshold == "" ? "inline" : "locator";
        Check(r.Read(), "row 1");
        Equal(Convert.ToHexString(blob), Convert.ToHexString((byte[])r.GetValue(0)), $"BLOB {how}");
        Equal(clob, r.GetString(1), $"CLOB {how}");
        Equal(dbclob, r.GetString(2), $"DBCLOB {how}");
        Check(r.GetString(3).Contains("<b>é</b>"), $"XML {how}: {r.GetString(3)}");
        Check(r.Read(), "row 2");
        Equal("09", Convert.ToHexString((byte[])r.GetValue(0)), $"short BLOB {how}");
        Equal("short", r.GetString(1), $"short CLOB {how}");
        Equal("短い", r.GetString(2), $"short DBCLOB {how}");
        Check(r.IsDBNull(3), $"null XML {how}");
        Equal(typeof(byte[]), r.GetFieldType(0), "BLOB field type");
        Equal(typeof(string), r.GetFieldType(1), "CLOB field type");
    }
});

Add("schema", "reports base table, key, alias, expression and identity columns", () =>
{
    using var c = Open();
    TryExec(c, $"DROP TABLE {lib}.SSLT_K");
    Exec(c, $@"CREATE TABLE {lib}.SSLT_K (ID INT NOT NULL PRIMARY KEY, CODE CHAR(5) NOT NULL UNIQUE,
               NAME VARCHAR(20), GEN INT GENERATED ALWAYS AS IDENTITY)");
    using var cmd = c.CreateCommand();
    cmd.CommandText = $"SELECT ID, CODE, NAME AS ALIASNAME, ID + 1 AS EXPR, GEN FROM {lib}.SSLT_K";
    using var r = cmd.ExecuteReader();
    var t = r.GetSchemaTable()!;
    foreach (DataRow row in t.Rows)
        Console.WriteLine($"    {row["ColumnName"],-10} base={row["BaseSchemaName"]}.{row["BaseTableName"]}.{row["BaseColumnName"]} key={row["IsKey"]} unique={row["IsUnique"]} aliased={row["IsAliased"]} expr={row["IsExpression"]} identity={row["IsAutoIncrement"]} updatable={row["IsUpdatable"]}");
    DataRow Col(string name) => t.Rows.Cast<DataRow>().Single(x => (string)x["ColumnName"] == name);
    Equal("SSLT_K", Col("ID")["BaseTableName"] as string, "base table");
    Equal(lib, Col("ID")["BaseSchemaName"] as string, "base schema");
    Equal(true, Col("ID")["IsKey"], "primary key column is a key");
    Equal(true, Col("CODE")["IsKey"], "unique column is a key");
    Equal(true, Col("CODE")["IsUnique"], "unique column is unique");
    Equal(false, Col("ALIASNAME")["IsKey"], "plain column is no key");
    Equal("NAME", Col("ALIASNAME")["BaseColumnName"] as string, "base column of an alias");
    Equal(true, Col("ALIASNAME")["IsAliased"], "alias");
    Equal(true, Col("EXPR")["IsExpression"], "expression");
    Equal(true, Col("GEN")["IsAutoIncrement"], "identity");
});

Add("pool", "does not pool a session whose schema changed", () =>
{
    SharpSeries.Pool.ConnectionPool.ClearAllPools();
    string first, second, third;
    using (var c = Open()) first = (string)Scalar(c, "VALUES QSYS2.JOB_NAME")!;
    using (var c = Open()) second = (string)Scalar(c, "VALUES QSYS2.JOB_NAME")!;
    Equal(first, second, "a clean session is reused");
    using (var c = Open()) Exec(c, "SET SCHEMA QSYS2");
    using (var c = Open())
    {
        third = (string)Scalar(c, "VALUES QSYS2.JOB_NAME")!;
        Check(third != first, "the changed session was not reused");
        Equal(user.ToUpperInvariant(), ((string)Scalar(c, "VALUES CURRENT SCHEMA")!).Trim(), "default schema");
    }
});

Add("cancel", "ends the server job of a CL command that ignores a cancel", () =>
{
    using var c = Open();
    string job = (string)Scalar(c, "VALUES QSYS2.JOB_NAME")!;
    using var cmd = c.CreateCommand();
    cmd.CommandText = "CALL QSYS2.QCMDEXC('DLYJOB DLY(120)')";
    cmd.CommandTimeout = 2;
    var watch = System.Diagnostics.Stopwatch.StartNew();
    try { cmd.ExecuteNonQuery(); throw new CheckFailed("no timeout"); }
    catch (TimeoutException) { }
    Console.WriteLine($"    gave up after {watch.Elapsed.TotalSeconds:F1} s; server job {job}");
    Thread.Sleep(3000);
    using var other = Open();
    string? status = Scalar(other, "SELECT V_JOB_STATUS CONCAT '/' CONCAT COALESCE(V_ACTIVE_JOB_STATUS, '-') FROM TABLE(QSYS2.GET_JOB_INFO(?)) X", job) as string;
    Console.WriteLine($"    job status afterwards: {status?.Trim()}");
    Check(status is null || !status.StartsWith("ACTIVE"), $"the job is still running ({status})");
});

Add("readonly", "rolls back what a function called by a read-only query changes", () =>
{
    using var c = Open();
    TryExec(c, $"DROP TABLE {lib}.SSLT_RO");
    Exec(c, $"CREATE TABLE {lib}.SSLT_RO (N INT)");
    string journaled = Scalar(c, $"SELECT JOURNALED FROM TABLE(QSYS2.OBJECT_STATISTICS('{lib}', '*FILE', 'SSLT_RO')) X") as string ?? "?";
    Console.WriteLine($"    SSLT_RO journaled: {journaled}");
    // An SQL function runs its statements at the commitment control level it was created
    // with. One created under commitment control is caught; one created with *NONE is not.
    Exec(c, $@"CREATE OR REPLACE FUNCTION {lib}.SSLT_WRITE () RETURNS INT LANGUAGE SQL MODIFIES SQL DATA NOT DETERMINISTIC
               SET OPTION COMMIT = *CHG
               BEGIN INSERT INTO {lib}.SSLT_RO VALUES (1); RETURN 1; END");
    Exec(c, $@"CREATE OR REPLACE FUNCTION {lib}.SSLT_WRITEN () RETURNS INT LANGUAGE SQL MODIFIES SQL DATA NOT DETERMINISTIC
               SET OPTION COMMIT = *NONE
               BEGIN INSERT INTO {lib}.SSLT_RO VALUES (2); RETURN 1; END");

    foreach (var how in new[] { "Read Only=true", "SetReadOnly" })
    {
        using var ro = how == "SetReadOnly" ? Open() : Open(how);
        if (how == "SetReadOnly") ro.SetReadOnly(true);
        try
        {
            object? v = Scalar(ro, $"SELECT {lib}.SSLT_WRITE() FROM SYSIBM.SYSDUMMY1");
            Console.WriteLine($"    {how}: the query ran (returned {v})");
        }
        catch (Db2Exception ex)
        {
            Console.WriteLine($"    {how}: the query failed: {ex.Message}");
        }
        Equal(0, Convert.ToInt32(Scalar(c, $"SELECT COUNT(*) FROM {lib}.SSLT_RO WHERE N = 1")), $"{how}: rows the function inserted");
        try { Exec(ro, $"DELETE FROM {lib}.SSLT_RO"); throw new CheckFailed("ExecuteNonQuery allowed"); }
        catch (InvalidOperationException) { }

        try { Scalar(ro, $"SELECT {lib}.SSLT_WRITEN() FROM SYSIBM.SYSDUMMY1"); } catch (Db2Exception) { }
        Console.WriteLine($"    {how}: a COMMIT(*NONE) function's insert {(Convert.ToInt32(Scalar(c, $"SELECT COUNT(*) FROM {lib}.SSLT_RO WHERE N = 2")) > 0 ? "was kept (beyond reach, as documented)" : "was undone")}");
        Exec(c, $"DELETE FROM {lib}.SSLT_RO");
    }
});

Add("package", "prepares statements into an SQL package (extended dynamic)", () =>
{
    using (var c = Open())
        TryExec(c, $"CALL QSYS2.QCMDEXC('DLTSQLPKG SQLPKG({lib}/SSLT*)')");
    for (int i = 0; i < 2; i++)
    {
        using var c = Open($"Extended Dynamic=true;Package=SSLT;Package Library={lib}");
        Equal(1, Convert.ToInt32(Scalar(c, "SELECT COUNT(*) FROM SYSIBM.SYSDUMMY1 WHERE ? > 0", 1)), "query in a package");
        Equal(1, Convert.ToInt32(Scalar(c, "VALUES 1")), "query outside the package");
    }
    using var check = Open();
    var name = Scalar(check, $"SELECT PACKAGE_NAME FROM QSYS2.SYSPACKAGE WHERE PACKAGE_SCHEMA = '{lib}' AND PACKAGE_NAME LIKE 'SSLT%'") as string;
    Console.WriteLine($"    package: {lib}/{name}");
    Check(name != null, "the package exists");
    // Pooled sessions keep the package open: end them before deleting it.
    SharpSeries.Pool.ConnectionPool.ClearAllPools();
    TryExec(check, $"CALL QSYS2.QCMDEXC('DLTSQLPKG SQLPKG({lib}/SSLT*)')");
});

Add("nested", "updates rows one by one while a reader over them stays open", () =>
{
    using var c = Open();
    TryExec(c, $"DROP TABLE {lib}.SSLT_N");
    Exec(c, $"CREATE TABLE {lib}.SSLT_N (ID INT NOT NULL, DONE INT NOT NULL DEFAULT 0, PAD CHAR(2000) NOT NULL DEFAULT '')");
    // About 2 KB a row, so the reader needs several fetch blocks.
    Exec(c, $"INSERT INTO {lib}.SSLT_N (ID) SELECT ORDINAL_POSITION FROM QSYS2.SYSCOLUMNS WHERE TABLE_SCHEMA = 'QSYS2' AND TABLE_NAME = 'SYSCOLUMNS' UNION ALL SELECT 1000 + ROW_NUMBER() OVER () FROM QSYS2.SYSCOLUMNS FETCH FIRST 600 ROWS ONLY");
    int total = Convert.ToInt32(Scalar(c, $"SELECT COUNT(*) FROM {lib}.SSLT_N"));
    using var cmd = c.CreateCommand();
    cmd.CommandText = $"SELECT ID FROM {lib}.SSLT_N";
    using var r = cmd.ExecuteReader();
    int seen = 0;
    while (r.Read())
    {
        Exec(c, $"UPDATE {lib}.SSLT_N SET DONE = 1 WHERE ID = ?", r.GetInt32(0));
        seen++;
    }
    Equal(total, seen, "rows read while updating");
    Equal(total, Convert.ToInt32(Scalar(c, $"SELECT COUNT(*) FROM {lib}.SSLT_N WHERE DONE = 1")), "rows updated");
    TryExec(c, $"DROP TABLE {lib}.SSLT_N");
});

Add("libraries", "sets the job's library list and default schema from Libraries", () =>
{
    string UserLibs(DbConnection c)
    {
        using var cmd = c.CreateCommand();
        cmd.CommandText = "SELECT SCHEMA_NAME FROM QSYS2.LIBRARY_LIST_INFO WHERE TYPE = 'USER' ORDER BY ORDINAL_POSITION";
        using var r = cmd.ExecuteReader();
        var names = new List<string>();
        while (r.Read()) names.Add(r.GetString(0).Trim());
        return string.Join(",", names);
    }
    using (var c = Open($"Libraries=QGPL,{lib}"))
    {
        Equal($"QGPL,{lib}", UserLibs(c), "replaced user library list");
        Equal("QGPL", Convert.ToString(Scalar(c, "VALUES CURRENT SCHEMA"))!.Trim(), "default schema is the first library");
    }
    using (var c = Open($"Libraries={lib},*LIBL;Naming=System"))
        Check(UserLibs(c).StartsWith(lib + ","), $"library added in front of *LIBL ({UserLibs(c)})");
    using (var c = Open($"Libraries=SSLTNOLIB,{lib}"))
        Equal(lib, UserLibs(c), "a missing library is skipped and the rest still replace the list");
});

Add("lobout", "LOB output parameters of a procedure, inline and above the LOB threshold", () =>
{
    using var c = Open();
    TryExec(c, $"DROP PROCEDURE {lib}.SSLT_LOBOUT");
    Exec(c, $"CREATE PROCEDURE {lib}.SSLT_LOBOUT (IN N INT, OUT C CLOB(1M), OUT B BLOB(1M), OUT D DBCLOB(100K) CCSID 1200, OUT E CLOB(1M)) LANGUAGE SQL " +
        "BEGIN SET C = REPEAT(CAST('xé' AS CLOB(1M)), N); SET B = CAST(REPEAT(CAST('y' AS CLOB(1M)), N) AS BLOB(1M)); " +
        "SET D = REPEAT(CAST('日本' AS DBCLOB(100K) CCSID 1200), N); SET E = NULL; END");
    try
    {
        Db2Command Call(Db2Connection conn)
        {
            var call = new Db2Command($"{lib}.SSLT_LOBOUT", conn) { CommandType = CommandType.StoredProcedure };
            call.Parameters.Add(new Db2Parameter { Value = 0 });
            for (int i = 0; i < 4; i++) call.Parameters.Add(new Db2Parameter { Direction = ParameterDirection.Output });
            return call;
        }
        void Expect(Db2Command call, int n, string how)
        {
            call.Parameters[0].Value = n;
            call.ExecuteNonQuery();
            Equal(string.Concat(Enumerable.Repeat("xé", n)), call.Parameters[1].Value as string, $"CLOB output ({how})");
            Equal(n, (call.Parameters[2].Value as byte[])?.Length ?? -1, $"BLOB output ({how})");
            Equal(string.Concat(Enumerable.Repeat("日本", n)), call.Parameters[3].Value as string, $"DBCLOB output ({how})");
            Equal(DBNull.Value, call.Parameters[4].Value, $"NULL CLOB output ({how})");
        }

        // Within the LOB threshold (the default, 15 MB) the values come back inline.
        using (var call = Call(c)) Expect(call, 30000, "inline");

        // Declared larger than the threshold, the server sends locators, which are read
        // before the call returns: on their own, prepared and run twice, in a transaction.
        using (var low = Open("LOB Threshold=1000"))
        {
            using (var call = Call(low)) Expect(call, 30000, "locators");
            using (var call = Call(low)) Expect(call, 10, "locators, short values");
            using (var call = Call(low))
            {
                call.Prepare();
                Expect(call, 5000, "prepared");
                Expect(call, 7000, "prepared, again");
            }
            using (var tx = low.BeginTransaction())
            using (var call = Call(low))
            {
                call.Transaction = tx;
                Expect(call, 3000, "in a transaction");
                tx.Commit();
            }
        }
    }
    finally { TryExec(c, $"DROP PROCEDURE {lib}.SSLT_LOBOUT"); }
});

Add("getschema", "GetSchema reads tables, columns, keys, indexes and procedures from the catalog", () =>
{
    using var c = Open();
    TryExec(c, $"DROP PROCEDURE {lib}.SSLT_SP");
    TryExec(c, $"DROP TABLE {lib}.SSLT_SC");
    Exec(c, $"CREATE TABLE {lib}.SSLT_SC (ID INTEGER NOT NULL PRIMARY KEY, NAME VARCHAR(20), AMOUNT DECIMAL(9,2))");
    Exec(c, $"CREATE INDEX {lib}.SSLT_SCI ON {lib}.SSLT_SC (NAME DESC)");
    Exec(c, $"CREATE PROCEDURE {lib}.SSLT_SP (IN A INTEGER, OUT B VARCHAR(10), INOUT C DECIMAL(7,2)) LANGUAGE SQL BEGIN SET B = 'X'; END");
    try
    {
        var collections = c.GetSchema();
        Check(collections.Rows.Count >= 15, "MetaDataCollections lists the collections");
        Equal(1, c.GetSchema("Schemas", new[] { lib }).Rows.Count, "Schemas row for the library");
        var tables = c.GetSchema("Tables", new[] { lib, "SSLT_SC" });
        Equal(1, tables.Rows.Count, "Tables rows");
        Equal("TABLE", tables.Rows[0]["TABLE_TYPE"], "TABLE_TYPE");
        var columns = c.GetSchema("Columns", new[] { lib, "SSLT_SC" });
        Equal("ID,NAME,AMOUNT", string.Join(",", columns.Rows.Cast<DataRow>().Select(r => r["COLUMN_NAME"])), "Columns in order");
        var pk = c.GetSchema("PrimaryKeys", new[] { lib, "SSLT_SC" });
        Equal("ID", pk.Rows[0]["COLUMN_NAME"], "primary key column");
        var ix = c.GetSchema("IndexColumns", new[] { lib, "SSLT_SC", "SSLT_SCI" });
        Equal("NAME", ix.Rows[0]["COLUMN_NAME"], "index column");
        Equal(1, c.GetSchema("Indexes", new[] { lib, "SSLT_SC", null }).Rows.Cast<DataRow>().Count(r => (string)r["INDEX_NAME"] == "SSLT_SCI"), "index listed");
        Equal(1, c.GetSchema("Procedures", new[] { lib, "SSLT_SP" }).Rows.Count, "Procedures rows");
        var parms = c.GetSchema("ProcedureParameters", new[] { lib, "SSLT_SP" });
        Equal("IN,OUT,INOUT", string.Join(",", parms.Rows.Cast<DataRow>().Select(r => r["PARAMETER_MODE"])), "parameter modes");
        c.GetSchema("Views", new[] { lib });
        c.GetSchema("ForeignKeys", new[] { lib });
        Check(c.GetSchema("DataTypes").Rows.Count > 10, "DataTypes");

        using var call = new Db2Command($"{lib}.SSLT_SP", c) { CommandType = CommandType.StoredProcedure };
        Db2CommandBuilder.DeriveParameters(call);
        Equal("A,B,C", string.Join(",", call.Parameters.Cast<Db2Parameter>().Select(p => p.ParameterName)), "derived names");
        Equal(ParameterDirection.Output, call.Parameters[1].Direction, "derived direction");
        Equal(DbType.Decimal, call.Parameters[2].DbType, "derived type");

        // An unqualified name: the default schema with SQL naming, the library list with system naming.
        using (var sqlNaming = Open($"Libraries={lib}"))
        using (var bare = new Db2Command("SSLT_SP", sqlNaming) { CommandType = CommandType.StoredProcedure })
        {
            Db2CommandBuilder.DeriveParameters(bare);
            Equal(3, bare.Parameters.Count, "derived from the default schema (SQL naming)");
        }
        using (var systemNaming = Open($"Libraries={lib},*LIBL;Naming=System"))
        using (var bare = new Db2Command("SSLT_SP", systemNaming) { CommandType = CommandType.StoredProcedure })
        {
            Db2CommandBuilder.DeriveParameters(bare);
            Equal(3, bare.Parameters.Count, "derived through the library list (system naming)");
        }
        using (var missing = new Db2Command("SSLT_NOSUCHSP", c) { CommandType = CommandType.StoredProcedure })
        {
            try { Db2CommandBuilder.DeriveParameters(missing); Check(false, "an unknown procedure throws"); }
            catch (InvalidOperationException) { }
        }
    }
    finally
    {
        TryExec(c, $"DROP PROCEDURE {lib}.SSLT_SP");
        TryExec(c, $"DROP TABLE {lib}.SSLT_SC");
    }
});

Add("adapter", "Db2DataAdapter fills a DataTable and writes inserts, updates and deletes from Db2CommandBuilder", () =>
{
    using var c = Open();
    TryExec(c, $"DROP TABLE {lib}.SSLT_DA");
    Exec(c, $"CREATE TABLE {lib}.SSLT_DA (ID INTEGER NOT NULL PRIMARY KEY, NAME VARCHAR(20), AMOUNT DECIMAL(9,2))");
    try
    {
        Exec(c, $"INSERT INTO {lib}.SSLT_DA VALUES (1, 'one', 1.50), (2, 'two', NULL), (3, 'three', 3.00)");
        using var adapter = new Db2DataAdapter($"SELECT ID, NAME, AMOUNT FROM {lib}.SSLT_DA ORDER BY ID", c);
        using var builder = new Db2CommandBuilder(adapter);
        var table = new DataTable();
        Equal(3, adapter.Fill(table), "rows filled");

        table.Rows[0]["NAME"] = "uno";
        table.Rows[1]["AMOUNT"] = 2.25m;
        table.Rows[2].Delete();
        table.Rows.Add(4, "four", DBNull.Value);
        Equal(4, adapter.Update(table), "rows updated");

        Equal("1:uno:1.50|2:two:2.25|4:four:", string.Join("|",
            ReadRows(c, $"SELECT ID, NAME, AMOUNT FROM {lib}.SSLT_DA ORDER BY ID")), "table after update");
    }
    finally { TryExec(c, $"DROP TABLE {lib}.SSLT_DA"); }

    static IEnumerable<string> ReadRows(DbConnection c, string sql)
    {
        using var cmd = c.CreateCommand();
        cmd.CommandText = sql;
        using var r = cmd.ExecuteReader();
        var rows = new List<string>();
        while (r.Read())
            rows.Add($"{r.GetInt32(0)}:{(r.IsDBNull(1) ? "" : r.GetString(1))}:{(r.IsDBNull(2) ? "" : r.GetDecimal(2).ToString("0.00", System.Globalization.CultureInfo.InvariantCulture))}");
        return rows;
    }
});

Add("scope", "TransactionScope commits or rolls back the work of the connections opened in it", () =>
{
    using var setup = Open("Pooling=false");
    void Cl(string command) => Exec(setup, "CALL QSYS2.QCMDEXC(?)", command);
    void TryCl(string command) { try { Cl(command); } catch (Db2Exception) { } }
    void Cleanup()
    {
        TryExec(setup, $"DROP TABLE {lib}.SSLT_TS");
        TryCl($"DLTJRN JRN({lib}/SSLTJRN)");
        TryCl($"DLTJRNRCV JRNRCV({lib}/SSLTRCV*) DLTOPT(*IGNINQMSG)");
    }
    Cleanup();
    try
    {
        Exec(setup, $"CREATE TABLE {lib}.SSLT_TS (N INTEGER)");
        Cl($"CRTJRNRCV JRNRCV({lib}/SSLTRCV1)");
        Cl($"CRTJRN JRN({lib}/SSLTJRN) JRNRCV({lib}/SSLTRCV1)");
        Cl($"STRJRNPF FILE({lib}/SSLT_TS) JRN({lib}/SSLTJRN)");

        using (var scope = new System.Transactions.TransactionScope())
        {
            using (var a = Open()) Exec(a, $"INSERT INTO {lib}.SSLT_TS VALUES (1)");
            using (var b = Open()) Exec(b, $"INSERT INTO {lib}.SSLT_TS VALUES (2)"); // same session, same transaction
            scope.Complete();
        }
        using (new System.Transactions.TransactionScope())
        {
            using var a = Open();
            Exec(a, $"INSERT INTO {lib}.SSLT_TS VALUES (3)");
        } // not completed: rolled back

        Equal(3L, Convert.ToInt64(Scalar(setup, $"SELECT COALESCE(SUM(N), 0) FROM {lib}.SSLT_TS")), "only the completed scope's rows");
    }
    finally
    {
        TryCl($"ENDJRNPF FILE({lib}/SSLT_TS)");
        Cleanup();
    }
});

Add("savepoint", "Db2Transaction.Save / Rollback(name) / Release undo part of a transaction", () =>
{
    using var setup = Open("Pooling=false");
    void Cl(string command) => Exec(setup, "CALL QSYS2.QCMDEXC(?)", command);
    void TryCl(string command) { try { Cl(command); } catch (Db2Exception) { } }
    void Cleanup()
    {
        TryExec(setup, $"DROP TABLE {lib}.SSLT_SP");
        TryCl($"DLTJRN JRN({lib}/SSLTJRNS)");
        TryCl($"DLTJRNRCV JRNRCV({lib}/SSLTRCVS*) DLTOPT(*IGNINQMSG)");
    }
    Cleanup();
    try
    {
        Exec(setup, $"CREATE TABLE {lib}.SSLT_SP (N INTEGER)");
        Cl($"CRTJRNRCV JRNRCV({lib}/SSLTRCVS1)");
        Cl($"CRTJRN JRN({lib}/SSLTJRNS) JRNRCV({lib}/SSLTRCVS1)");
        Cl($"STRJRNPF FILE({lib}/SSLT_SP) JRN({lib}/SSLTJRNS)");

        using (var c = Open("Pooling=false"))
        using (var tx = c.BeginTransaction())
        {
            int Run(string sql) { using var cmd = c.CreateCommand(); cmd.Transaction = tx; cmd.CommandText = sql; return cmd.ExecuteNonQuery(); }
            Run($"INSERT INTO {lib}.SSLT_SP VALUES (1)");
            tx.Save("before two");
            Run($"INSERT INTO {lib}.SSLT_SP VALUES (2)");
            tx.Rollback("before two");
            Run($"INSERT INTO {lib}.SSLT_SP VALUES (4)");
            tx.Save("SP2");
            tx.Release("SP2");
            tx.Commit();
        }
        Equal(5L, Convert.ToInt64(Scalar(setup, $"SELECT COALESCE(SUM(N), 0) FROM {lib}.SSLT_SP")), "rows 1 and 4 kept, 2 rolled back");
    }
    finally
    {
        TryCl($"ENDJRNPF FILE({lib}/SSLT_SP)");
        Cleanup();
    }
});

Add("infomessage", "an SQL warning raises Db2Connection.InfoMessage", () =>
{
    using var c = Open();
    var seen = new List<Db2Warning>();
    c.InfoMessage += (_, e) => seen.Add(e.Warning);
    TryExec(c, $"DROP TABLE {lib}.SSLT_W");
    Exec(c, $"CREATE TABLE {lib}.SSLT_W (C CHAR(3))");
    try
    {
        // A grant to oneself, a DELETE without WHERE on an empty table and a truncating
        // assignment each draw a warning on some releases; at least one must arrive.
        TryExec(c, $"INSERT INTO {lib}.SSLT_W SELECT CAST('abcdef' AS CHAR(3)) FROM SYSIBM.SYSDUMMY1");
        using (var cmd = c.CreateCommand())
        {
            cmd.CommandText = "SELECT CAST('abcdef' AS CHAR(3)) FROM SYSIBM.SYSDUMMY1";
            using var r = cmd.ExecuteReader();
            while (r.Read()) { }
        }
        TryExec(c, $"GRANT SELECT ON {lib}.SSLT_W TO {user}");
        TryExec(c, $"CREATE OR REPLACE VARIABLE {lib}.SSLT_WV CHAR(2) DEFAULT 'abc'");
        foreach (var w in seen) Console.WriteLine($"    warning SQL{w.SqlCode} {w.SqlState}: {w.Message}");
        Check(seen.Count > 0, "at least one warning was raised");
        Check(seen.All(w => w.SqlCode > 0 && w.SqlCode != 100), "only positive SQLCODEs");
    }
    finally
    {
        TryExec(c, $"DROP VARIABLE {lib}.SSLT_WV");
        TryExec(c, $"DROP TABLE {lib}.SSLT_W");
    }
});

Add("serverjob", "Db2Connection.ServerJob names the QZDASOINIT job serving the connection", () =>
{
    using var c = Open();
    var job = c.ServerJob;
    Console.WriteLine($"    {job}");
    Check(job != null, "ServerJob is set");
    Equal(Convert.ToString(Scalar(c, "VALUES QSYS2.JOB_NAME"))!.Trim(), job, "matches QSYS2.JOB_NAME");
});

Add("compression", "RLE reply compression gives the same rows as an uncompressed fetch", () =>
{
    const string sql = "SELECT TABLE_NAME, TABLE_SCHEMA, CAST(COALESCE(TABLE_TEXT, '') AS CHAR(200)) FROM QSYS2.SYSTABLES FETCH FIRST 3000 ROWS ONLY";
    List<string> Fetch(string extra, out long ms)
    {
        var sw = System.Diagnostics.Stopwatch.StartNew();
        using var c = Open("Pooling=false;" + extra);
        using var cmd = c.CreateCommand();
        cmd.CommandText = sql;
        using var r = cmd.ExecuteReader();
        var rows = new List<string>();
        while (r.Read()) rows.Add($"{r.GetString(0)}|{r.GetString(1)}|{r.GetString(2)}");
        ms = sw.ElapsedMilliseconds;
        return rows;
    }
    var on = Fetch("Data Compression=true", out long onMs);
    var off = Fetch("Data Compression=false", out long offMs);
    Console.WriteLine($"    {on.Count} rows: compressed {onMs} ms, uncompressed {offMs} ms");
    Check(on.Count > 0, "rows came back");
    Check(on.SequenceEqual(off), "the same rows either way");
});

Add("poolopts", "Min Pool Size warms the pool, ClearPool empties it, Connection Lifetime retires sessions", () =>
{
    const string extra = "Min Pool Size=2;Connection Lifetime=2";
    string first;
    using (var c = Open(extra)) first = c.ServerJob!;
    System.Threading.Thread.Sleep(2500);
    using (var c = Open(extra))
        Check(c.ServerJob != first, "a session past its lifetime is not reused");
    using (var c = Open(extra)) Db2Connection.ClearPool(c);
    Db2Connection.ClearAllPools();
});

Add("batch", "inserts many rows in one blocked execute through Db2Batch", () =>
{
    using var c = Open();
    TryExec(c, $"DROP TABLE {lib}.SSLT_B");
    Exec(c, $"CREATE TABLE {lib}.SSLT_B (ID INT NOT NULL, NAME VARCHAR(20), AMT DECIMAL(9,2))");
    const int n = 2500;
    var batch = (SharpSeries.Data.Db2Batch)c.CreateBatch();
    for (int i = 0; i < n; i++)
    {
        var cmd = new SharpSeries.Data.Db2BatchCommand($"INSERT INTO {lib}.SSLT_B (ID, NAME, AMT) VALUES (@id, @name, @amt)");
        cmd.Parameters.Add(new SharpSeries.Data.Db2Parameter { ParameterName = "@id", Value = i });
        cmd.Parameters.Add(new SharpSeries.Data.Db2Parameter { ParameterName = "@name", Value = i % 7 == 0 ? DBNull.Value : new string('x', i % 20) });
        cmd.Parameters.Add(new SharpSeries.Data.Db2Parameter { ParameterName = "@amt", Value = i % 3 == 0 ? (object)i : i / 4m });
        batch.BatchCommands.Add(cmd);
    }
    var sw = System.Diagnostics.Stopwatch.StartNew();
    int affected = batch.ExecuteNonQuery();
    sw.Stop();
    Equal(n, affected, "rows affected by the batch");
    Equal(1, batch.BatchCommands[0].RecordsAffected, "per-command rows affected");
    Equal(n, Convert.ToInt32(Scalar(c, $"SELECT COUNT(*) FROM {lib}.SSLT_B")), "rows in the table");
    Equal(n / 7 + 1, Convert.ToInt32(Scalar(c, $"SELECT COUNT(*) FROM {lib}.SSLT_B WHERE NAME IS NULL")), "null rows");
    Equal(499.75m, Convert.ToDecimal(Scalar(c, $"SELECT AMT FROM {lib}.SSLT_B WHERE ID = 1999")), "rescaled decimal");
    Check(sw.ElapsedMilliseconds < 20000, $"{n} rows in {sw.ElapsedMilliseconds} ms");

    TryExec(c, $"DROP TABLE {lib}.SSLT_B");
});

Add("named", "binds @name and :name markers by name, repeated and out of order", () =>
{
    using var c = Open();
    using var cmd = c.CreateCommand();
    cmd.CommandText = "SELECT CAST(@b AS INT) * 10 + CAST(:a AS INT), CAST(@a AS INT), '@a' FROM SYSIBM.SYSDUMMY1";
    var pb = cmd.CreateParameter(); pb.ParameterName = "@b"; pb.Value = 4; cmd.Parameters.Add(pb);
    var pa = cmd.CreateParameter(); pa.ParameterName = "a"; pa.Value = 2; cmd.Parameters.Add(pa);
    using var r = cmd.ExecuteReader();
    Check(r.Read(), "a row");
    Equal(42, r.GetInt32(0), "named markers bound by name");
    Equal(2, r.GetInt32(1), "repeated name");
    Equal("@a", r.GetString(2), "marker text inside a literal left alone");
});

Add("autocommit", "keeps each statement outside a transaction without a COMMIT", () =>
{
    using var c = Open();
    using var other = Open();
    TryExec(c, $"DROP TABLE {lib}.SSLT_A");
    Exec(c, $"CREATE TABLE {lib}.SSLT_A (ID INT)");
    Exec(c, $"INSERT INTO {lib}.SSLT_A VALUES (1)");
    Equal(1, Convert.ToInt32(Scalar(other, $"SELECT COUNT(*) FROM {lib}.SSLT_A")), "row seen from another connection");
    using (var tx = c.BeginTransaction()) { }
    Exec(c, $"INSERT INTO {lib}.SSLT_A VALUES (2)");
    Equal(2, Convert.ToInt32(Scalar(other, $"SELECT COUNT(*) FROM {lib}.SSLT_A")), "row after a rolled-back transaction seen from another connection");
    TryExec(c, $"DROP TABLE {lib}.SSLT_A");
});

Add("resultsets", "reads every result set of a procedure, then its OUT parameter", () =>
{
    using var c = Open();
    Exec(c, $@"CREATE OR REPLACE PROCEDURE {lib}.SSLT_RS (IN N INT, OUT TOTAL INT)
               LANGUAGE SQL DYNAMIC RESULT SETS 2
               BEGIN
                 DECLARE C1 CURSOR WITH RETURN FOR
                   SELECT ORDINAL_POSITION AS POS FROM QSYS2.SYSCOLUMNS
                   WHERE TABLE_SCHEMA = 'QSYS2' AND TABLE_NAME = 'SYSCOLUMNS' AND ORDINAL_POSITION <= N ORDER BY 1;
                 DECLARE C2 CURSOR WITH RETURN FOR VALUES ('a', N), ('b', N + 1);
                 SET TOTAL = N * 10;
                 OPEN C1; OPEN C2;
               END");
    using var cmd = c.CreateCommand();
    cmd.CommandText = $"CALL {lib}.SSLT_RS(?, ?)";
    var n = new Db2Parameter { Value = 3 };
    var total = new Db2Parameter { Direction = ParameterDirection.Output, DbType = DbType.Int32 };
    cmd.Parameters.Add(n); cmd.Parameters.Add(total);
    for (int pass = 1; pass <= 2; pass++)
    {
        using (var r = cmd.ExecuteReader())
        {
            Equal("POS", r.GetName(0), $"pass {pass}: first result set's column");
            var first = new List<int>();
            while (r.Read()) first.Add(Convert.ToInt32(r.GetValue(0)));
            Equal("1,2,3", string.Join(",", first), $"pass {pass}: first result set");
            Check(r.NextResult(), $"pass {pass}: a second result set");
            Equal(2, r.FieldCount, $"pass {pass}: second result set's columns");
            var second = new List<string>();
            while (r.Read()) second.Add($"{r.GetString(0)}{r.GetInt32(1)}");
            Equal("a3,b4", string.Join(",", second), $"pass {pass}: second result set");
            Check(!r.NextResult(), $"pass {pass}: no third result set");
        }
        Equal(30, Convert.ToInt32(total.Value), $"pass {pass}: OUT TOTAL");
        Equal(1, Convert.ToInt32(Scalar(c, "VALUES 1")), $"pass {pass}: the session still works");
        cmd.Prepare();   // the second pass runs the prepared CALL
    }

    // Leaving result sets unread still releases them.
    using (var r = cmd.ExecuteReader()) Check(r.Read(), "a row before closing early");
    Equal(1, Convert.ToInt32(Scalar(c, "VALUES 1")), "the session still works after closing early");
});

Add("prepared", "runs a prepared statement many times without preparing again", () =>
{
    using var c = Open();
    TryExec(c, $"DROP TABLE {lib}.SSLT_PR");
    Exec(c, $"CREATE TABLE {lib}.SSLT_PR (ID INT, NAME VARCHAR(20))");
    using (var ins = c.CreateCommand())
    {
        ins.CommandText = $"INSERT INTO {lib}.SSLT_PR VALUES (?, ?)";
        var id = new Db2Parameter { DbType = DbType.Int32 };
        var name = new Db2Parameter { DbType = DbType.String, Size = 20 };
        ins.Parameters.Add(id); ins.Parameters.Add(name);
        ins.Prepare();
        var sw = System.Diagnostics.Stopwatch.StartNew();
        for (int i = 1; i <= 200; i++) { id.Value = i; name.Value = $"n{i}"; ins.ExecuteNonQuery(); }
        Console.WriteLine($"    200 prepared inserts: {sw.ElapsedMilliseconds} ms");
    }
    using var sel = c.CreateCommand();
    sel.CommandText = $"SELECT NAME FROM {lib}.SSLT_PR WHERE ID = ?";
    var key = new Db2Parameter { DbType = DbType.Int32 };
    sel.Parameters.Add(key);
    sel.Prepare();
    for (int i = 1; i <= 200; i += 50)
    {
        key.Value = i;
        using var r = sel.ExecuteReader();
        Check(r.Read(), $"row {i}");
        Equal($"n{i}", r.GetString(0), $"row {i}'s name");
    }
    // While a reader of the prepared query is open, running it again uses a statement of its own.
    key.Value = 1;
    using (var outer = sel.ExecuteReader())
    {
        Check(outer.Read(), "outer reader");
        key.Value = 51;
        Equal("n51", sel.ExecuteScalar() as string, "same command while its reader is open");
    }
    TryExec(c, $"DROP TABLE {lib}.SSLT_PR");
});

Add("tls", "connects over TLS (needs a certificate assigned to the host servers)", () =>
{
    try
    {
        using var c = Open("Encrypt=true;TrustServerCertificate=true;Pooling=false");
        Equal(1, Convert.ToInt32(Scalar(c, "VALUES 1")), "query over TLS");
    }
    catch (Exception ex) when (ex is System.Net.Sockets.SocketException or System.Security.Authentication.AuthenticationException or IOException)
    {
        throw new Skip($"TLS is not available on this server: {ex.Message}");
    }
});

Add("dtaq", "creates FIFO, LIFO and keyed data queues on the data queue server and writes, peeks, reads, waits, clears and deletes", () =>
{
    using var dq = new DataQueueConnection(Cs("Pooling=false"));
    try { dq.OpenAsync().GetAwaiter().GetResult(); }
    catch (System.Net.Sockets.SocketException ex) { throw new Skip($"the data queue server is not reachable: {ex.Message}"); }
    int ccsid = dq.Ccsid;
    var fifo = new DataQueue(dq, "SSLTDQ", lib);
    var lifo = new DataQueue(dq, "SSLTDQL", lib);
    var keyed = new KeyedDataQueue(dq, "SSLTDQK", lib);
    void Drop(DataQueue q) { try { if (q.Exists()) q.Delete(); } catch (DataQueueException) { } }
    Drop(fifo); Drop(lifo); Drop(keyed);
    try
    {
        Check(!fifo.Exists(), "queue does not exist before create");
        fifo.Create(64512, new DataQueueCreateOptions { SaveSenderInformation = true, Description = "SharpSeries live test" });
        Check(fifo.Exists(), "queue exists after create");
        var a = fifo.GetAttributes();
        Equal(DataQueueType.Fifo, a.QueueType, "FIFO queue type");
        Equal(64512, a.MaxEntryLength, "max entry length");
        Check(a.SenderInformationIncluded, "sender information saved");
        Equal("SharpSeries live test", a.Description.TrimEnd(), "description");
        Console.WriteLine($"    {a}");

        Check(fifo.Read() == null, "no-wait read of an empty queue is null");
        var sw = System.Diagnostics.Stopwatch.StartNew();
        Check(fifo.Read(2) == null, "timed read of an empty queue is null");
        Check(sw.Elapsed.TotalSeconds >= 1.5 && sw.Elapsed.TotalSeconds < 15, $"timed read waited about 2 seconds ({sw.Elapsed.TotalSeconds:F1})");

        fifo.Write("one"); fifo.Write("two"); fifo.Write("three");
        Equal("one", fifo.Peek()?.GetString(ccsid).TrimEnd(), "peek sees the oldest");
        var first = fifo.Read();
        Equal("one", first?.GetString(ccsid).TrimEnd(), "peek did not remove the entry");
        Check(first!.SenderInfo != null && first.SenderInfo.UserName.Trim().Length > 0, $"sender information returned ({first.SenderInfo})");
        Console.WriteLine($"    sender {first.SenderInfo}");
        Equal("two", fifo.Read()?.GetString(ccsid).TrimEnd(), "FIFO order");
        fifo.Clear();
        Check(fifo.Read() == null, "clear removed the rest");

        var big = new byte[64512];
        new Random(7).NextBytes(big);
        fifo.Write(big);
        var bigBack = fifo.Read();
        Check(bigBack != null && big.AsSpan().SequenceEqual(bigBack.Data), "64512-byte entry read back");

        // A read that waits is satisfied by a write from another connection.
        var waiting = fifo.ReadAsync(30);
        Thread.Sleep(1000);
        using (var other = new DataQueueConnection(Cs("Pooling=false")))
        {
            other.Open();
            new DataQueue(other, "SSLTDQ", lib).Write("late");
        }
        Check(waiting.Wait(TimeSpan.FromSeconds(30)), "waiting read completed");
        Equal("late", waiting.Result?.GetString(ccsid).TrimEnd(), "waiting read got the late entry");

        lifo.Create(100, new DataQueueCreateOptions { Lifo = true });
        Equal(DataQueueType.Lifo, lifo.GetAttributes().QueueType, "LIFO queue type");
        Check(lifo.Read()?.SenderInfo == null, "empty LIFO read");
        lifo.Write("a"); lifo.Write("b");
        Equal("b", lifo.Read()?.GetString(ccsid).TrimEnd(), "LIFO order");
        try { lifo.Write(new byte[101]); throw new CheckFailed("an entry over the max length did not fail"); }
        catch (DataQueueException ex) { Console.WriteLine($"    too long: {ex.MessageId} {ex.Message}"); }

        keyed.Create(4, 50);
        var ka = keyed.GetAttributes();
        Equal(DataQueueType.Keyed, ka.QueueType, "keyed queue type");
        Equal(4, ka.KeyLength, "key length");
        keyed.Write("0003", "three"); keyed.Write("0001", "one"); keyed.Write("0002", "two"); keyed.Write("0002", "two-b");
        Equal("two", keyed.Peek("0002")?.GetString(ccsid).TrimEnd(), "peek equal");
        var eq = keyed.Read("0002");
        Equal("two", eq?.GetString(ccsid).TrimEnd(), "read equal");
        Equal("0002", eq?.GetKeyString(ccsid), "key returned");
        var gt = keyed.Read("0002", KeySearchType.GreaterThan);
        Equal("0003", gt?.GetKeyString(ccsid), "read greater than");
        var le = keyed.Peek("0001", KeySearchType.LessThanOrEqual);
        Equal("0001", le?.GetKeyString(ccsid), "peek less than or equal");
        Check(keyed.Read("0009") == null, "no entry with a missing key");
        Check(keyed.Read("0001", KeySearchType.LessThan) == null, "nothing less than the smallest key");
        keyed.Clear("0002");
        Check(keyed.Read("0002") == null, "clear by key removed that key");
        Equal("one", keyed.Read("0001")?.GetString(ccsid).TrimEnd(), "other keys remain");

        var missing = new DataQueue(dq, "SSLTNONE", lib);
        Check(!missing.Exists(), "missing queue does not exist");
        try { missing.Read(); throw new CheckFailed("reading a missing queue did not fail"); }
        catch (DataQueueException ex) { Check(ex.MessageId == "CPF9801", $"missing queue reports CPF9801 (got {ex.MessageId}: {ex.Message})"); }

        fifo.Delete();
        Check(!fifo.Exists(), "queue deleted");
    }
    finally
    {
        if (!dq.IsOpen) dq.Open();
        Drop(fifo); Drop(lifo); Drop(keyed);
    }
});

// Opens a remote command connection; skips the check if the server cannot be reached.
CommandConnection OpenCommands()
{
    var cmd = new CommandConnection(Cs("Pooling=false"));
    try { cmd.Open(); }
    catch (System.Net.Sockets.SocketException ex)
    {
        cmd.Dispose();
        throw new Skip($"the remote command server is not reachable: {ex.Message}");
    }
    return cmd;
}

Add("rmtcmd", "runs CL commands and reports the messages of one that fails", () =>
{
    using var cmd = OpenCommands();
    try
    {
        cmd.RunCommand($"DLTDTAARA DTAARA({lib}/SSLTRC)");
        var created = cmd.RunCommand($"CRTDTAARA DTAARA({lib}/SSLTRC) TYPE(*CHAR) LEN(20) VALUE('one')");
        Check(created.Success, $"CRTDTAARA succeeds: {string.Join(" | ", created.Messages)}");
        var changed = cmd.RunCommand($"CHGDTAARA DTAARA({lib}/SSLTRC) VALUE('two')");
        Check(changed.Success, $"CHGDTAARA succeeds: {string.Join(" | ", changed.Messages)}");
        using (var c = Open())
            Equal("two", (Scalar(c, "SELECT DATA_AREA_VALUE FROM QSYS2.DATA_AREA_INFO WHERE DATA_AREA_LIBRARY = ? AND DATA_AREA_NAME = 'SSLTRC'", lib) as string)?.TrimEnd(), "data area value");

        var failed = cmd.RunCommand($"CHKOBJ OBJ({lib}/SSLTNONE) OBJTYPE(*DTAARA)");
        Check(!failed.Success, "CHKOBJ of a missing object fails");
        var notFound = failed.Messages.FirstOrDefault(m => m.Id == "CPF9801");
        Check(notFound != null, $"CPF9801 returned (got {string.Join(", ", failed.Messages.Select(m => m.Id))})");
        Check(notFound!.Text.Contains("SSLTNONE"), $"message text names the object: {notFound.Text}");
        Check(notFound.Type == HostMessageType.Escape && notFound.Severity >= 30, $"escape message, severity {notFound.Severity}");
        if (cmd.DataStreamLevel >= 10) Check(!string.IsNullOrEmpty(notFound.SecondLevelText), "second-level text returned");
        Console.WriteLine($"    data stream level {cmd.DataStreamLevel}, job CCSID {cmd.JobCcsid}; {notFound}");

        cmd.ThrowOnFailure = true;
        try { cmd.RunCommand("SSLTNOSUCHCMD"); throw new CheckFailed("an unknown command throws"); }
        catch (CommandException ex) { Check(ex.Messages.Count > 0, $"exception carries messages ({ex.Message})"); }
        cmd.ThrowOnFailure = false;

        Check(cmd.RunCommand($"DLTDTAARA DTAARA({lib}/SSLTRC)").Success, "DLTDTAARA succeeds");
    }
    finally
    {
        cmd.ThrowOnFailure = false;
        cmd.RunCommand($"DLTDTAARA DTAARA({lib}/SSLTRC)");
    }
});

Add("pgmcall", "calls QWCRSVAL and QUSRJOBI and reads their output", () =>
{
    using var cmd = OpenCommands();
    int ccsid = cmd.JobCcsid;

    var sv = cmd.CallProgram("QSYS", "QWCRSVAL",
    [
        ProgramParameter.Output(200),
        ProgramParameter.Input(HostData.Int32(200)),
        ProgramParameter.Input(HostData.Int32(1)),
        ProgramParameter.Input(HostData.Text("QCCSID", 10, ccsid)),
        ProgramParameter.Input(new byte[4]),
    ]);
    Check(sv.Success, $"QWCRSVAL succeeds: {string.Join(" | ", sv.Messages)}");
    byte[] r = sv.GetOutput(0);
    Equal(1, HostData.ReadInt32(r, 0), "values returned");
    int at = HostData.ReadInt32(r, 4);
    Equal("QCCSID", HostData.ReadText(r, at, 10, ccsid), "system value name");
    Equal("B", HostData.ReadText(r, at + 10, 1, ccsid), "binary value");
    int qccsid = HostData.ReadInt32(r, at + 16);
    Check(qccsid > 0, $"QCCSID is {qccsid}");

    var job = cmd.CallProgram("QSYS", "QUSRJOBI",
    [
        ProgramParameter.Output(86),
        ProgramParameter.Input(HostData.Int32(86)),
        ProgramParameter.Input(HostData.Text("JOBI0100", 8, ccsid)),
        ProgramParameter.Input(HostData.Text("*", 26, ccsid)),
        ProgramParameter.Input(HostData.Text("", 16, ccsid)),
        ProgramParameter.InputOutput(new byte[8], 8),
    ]);
    Check(job.Success, $"QUSRJOBI succeeds: {string.Join(" | ", job.Messages)}");
    Equal("QZRCSRVS", HostData.ReadText(job.GetOutput(0), 8, 10, ccsid), "server job name");
    Console.WriteLine($"    QCCSID {qccsid}; job {HostData.ReadText(job.GetOutput(0), 28, 6, ccsid)}/{HostData.ReadText(job.GetOutput(0), 18, 10, ccsid)}/QZRCSRVS");

    var missing = cmd.CallProgram(lib, "SSLTNOPGM", [ProgramParameter.Output(4)]);
    Check(!missing.Success, "calling a missing program fails");
    Check(missing.Messages.Count > 0, "the failure carries messages");
    Console.WriteLine($"    missing program: return code 0x{missing.ReturnCode:X4}, {string.Join(" | ", missing.Messages)}");
});

Add("sysapi", "reads system values and the job, uses a user space and the user's message queue", () =>
{
    using var cmd = OpenCommands();
    var values = SystemValues.GetAsync(cmd, ["QDATE", "QCCSID", "QMODEL"]).GetAwaiter().GetResult();
    Check(values[0].IsCharacter && values[0].Text!.Length == 7 && values[0].Text!.All(char.IsAsciiDigit), $"QDATE is 7 digits, CYYMMDD: {values[0]}");
    Check(!values[1].IsCharacter && values[1].Integer > 0, $"QCCSID is a positive integer: {values[1]}");
    Check(values[2].Text?.Length > 0, $"QMODEL is set: {values[2]}");

    var job = JobInfo.GetCurrentAsync(cmd).GetAwaiter().GetResult();
    Equal("QZRCSRVS", job.Name, "current job name");
    Check(job.Number.Length == 6, $"job number: {job.Number}");
    Console.WriteLine($"    QDATE {values[0]}, QCCSID {values[1]}, QMODEL {values[2]}; job {job}, status {job.Status}");

    var space = new UserSpace(cmd, lib, "SSLTUS");
    try
    {
        space.CreateAsync(1024, replace: true, text: "SharpSeries live test").GetAwaiter().GetResult();
        space.WriteTextAsync(100, "hello user space").GetAwaiter().GetResult();
        Equal("hello user space", space.ReadTextAsync(100, 16).GetAwaiter().GetResult(), "user space text read back");
        Check(space.ReadAsync(0, 8).GetAwaiter().GetResult().All(b => b == 0), "untouched bytes are the initial value");
        space.WriteAsync(1020, [1, 2, 3, 4]).GetAwaiter().GetResult();
        Equal("01020304", Convert.ToHexString(space.ReadAsync(1020, 4).GetAwaiter().GetResult()), "bytes at the end");
        space.DeleteAsync().GetAwaiter().GetResult();
        try { space.ReadAsync(0, 1).GetAwaiter().GetResult(); throw new CheckFailed("reading a deleted user space throws"); }
        catch (CommandException ex) { Check(ex.MessageId != null, $"deleted user space: {ex.Message}"); }
    }
    finally
    {
        cmd.RunCommand($"DLTUSRSPC USRSPC({lib}/SSLTUS)");
    }

    var queue = MessageQueue.ForCurrentUser(cmd);
    string text = $"SSLT live test {Guid.NewGuid():N}";
    queue.SendInformationalAsync(text).GetAwaiter().GetResult();
    var last = queue.ReceiveAsync(MessageSelection.Last, action: ReceiveAction.Same).GetAwaiter().GetResult();
    Check(last != null, "a message is on the queue");
    Equal(text, last!.Text, "last message text");
    Equal(HostMessageType.Informational, last.Type, "message type");
    var removed = queue.ReceiveAsync(MessageSelection.Any, last.Key, ReceiveAction.Remove).GetAwaiter().GetResult();
    Equal(text, removed?.Text, "message received again by key and removed");
    Console.WriteLine($"    message key {Convert.ToHexString(last.Key)} from {last.SendingJob} at {last.SentAt}");
});

Add("ifs", "writes, reads, lists, renames and deletes IFS files under /tmp", () =>
{
    string dir = $"/tmp/sslt-{Guid.NewGuid():N}"[..20];
    var conn = new IfsConnection(Cs());
    try { conn.OpenAsync().GetAwaiter().GetResult(); }
    catch (System.Net.Sockets.SocketException ex)
    {
        conn.Dispose();
        throw new Skip($"the file server is not reachable: {ex.Message}");
    }
    try
    {
        var fs = new IfsFileSystem(conn);
        Check(conn.DatastreamLevel >= 16, $"datastream level {conn.DatastreamLevel} >= 16");
        fs.CreateDirectory(dir);
        Check(fs.GetInfo(dir).IsDirectory, "new directory is a directory");

        var bytes = Enumerable.Range(0, 1000).Select(i => (byte)(i * 7)).ToArray();
        fs.WriteAllBytes($"{dir}/bin.dat", bytes);
        Check(bytes.AsSpan().SequenceEqual(fs.ReadAllBytes($"{dir}/bin.dat")), "binary file read back");

        const string text = "Grüße, IFS! € 日本";
        fs.WriteAllTextAsync($"{dir}/text.txt", text).GetAwaiter().GetResult();
        Equal(text, fs.ReadAllTextAsync($"{dir}/text.txt").GetAwaiter().GetResult(), "text read back");
        var info = fs.GetInfo($"{dir}/text.txt");
        Equal(1208, info.Ccsid, "text file CCSID tag");
        Equal((long)System.Text.Encoding.UTF8.GetByteCount(text), info.Length, "text file size");
        Check(info.Owner is { Length: > 0 }, $"owner reported ({info.Owner})");
        Check(info.Modified > DateTimeOffset.UtcNow.AddHours(-1) && info.Modified < DateTimeOffset.UtcNow.AddHours(1), $"modified time {info.Modified:u} is now");

        var big = new byte[1_500_000];
        new Random(42).NextBytes(big);
        using (var s = fs.CreateAsync($"{dir}/big.bin").GetAwaiter().GetResult())
        {
            for (int at = 0; at < big.Length; at += 100_000)
                s.Write(big, at, Math.Min(100_000, big.Length - at));
            s.Flush();
            s.Position = 1_000_000;
            var part = new byte[10];
            s.ReadExactly(part);
            Check(big.AsSpan(1_000_000, 10).SequenceEqual(part), "seek and read inside the big file");
        }
        using (var s = fs.Append($"{dir}/big.bin"))
            s.Write([1, 2, 3]);
        var back = fs.ReadAllBytesAsync($"{dir}/big.bin").GetAwaiter().GetResult();
        Equal(big.Length + 3, back.Length, "big file size after append");
        Check(big.AsSpan().SequenceEqual(back.AsSpan(0, big.Length)), "big file read back");
        Equal(big.Length + 3L, fs.GetInfo($"{dir}/big.bin").Length, "big file size from list attributes");

        fs.CreateDirectory($"{dir}/sub");
        fs.Rename($"{dir}/bin.dat", $"{dir}/sub/moved.dat");
        Check(!fs.Exists($"{dir}/bin.dat") && fs.Exists($"{dir}/sub/moved.dat"), "renamed into the subdirectory");
        var names = fs.ListDirectory(dir).Select(e => e.Name).OrderBy(n => n, StringComparer.Ordinal).ToList();
        Equal("big.bin,sub,text.txt", string.Join(",", names), "directory listing");
        Equal("text.txt", string.Join(",", fs.ListDirectory(dir, "*.txt").Select(e => e.Name)), "pattern listing");

        try { fs.ReadAllBytes($"{dir}/missing"); throw new CheckFailed("reading a missing file did not fail"); }
        catch (IfsException ex) { Check(ex.IsNotFound, $"missing file reports not found ({ex.ReturnCode})"); }
    }
    finally
    {
        try
        {
            if (!conn.IsOpen) conn.Open();
            var fs = new IfsFileSystem(conn);
            if (fs.Exists(dir)) fs.DeleteDirectory(dir, recursive: true);
            Check(!fs.Exists(dir), "test directory deleted");
        }
        finally { conn.Dispose(); }
    }
});

Add("spool", "creates a spooled file, lists, reads, holds, releases and deletes it", () =>
{
    // Tag the file with unique user data so only the spooled file made here is touched.
    string tag = "SSLT" + Random.Shared.Next(100000, 999999);
    using (var c = Open())
    {
        Exec(c, $"CALL QSYS2.QCMDEXC('OVRPRTF FILE(QPRTLIBL) USRDTA({tag}) OVRSCOPE(*JOB)')");
        try { Exec(c, "CALL QSYS2.QCMDEXC('DSPLIBL OUTPUT(*PRINT)')"); }
        finally { TryExec(c, "CALL QSYS2.QCMDEXC('DLTOVR FILE(QPRTLIBL) LVL(*JOB)')"); }
    }
    using var sp = new SpooledFileConnection(Cs());
    try { sp.OpenAsync().GetAwaiter().GetResult(); }
    catch (Exception ex)
    {
        // Remove the spooled file made above through SQL, then skip if the server is
        // unreachable or fail if it is reachable but the connection failed.
        using (var c = Open())
        {
            using var cmd = c.CreateCommand();
            cmd.CommandText = "SELECT JOB_NAME, FILE_NUMBER FROM QSYS2.OUTPUT_QUEUE_ENTRIES_BASIC WHERE USER_DATA = ? AND SPOOLED_FILE_NAME = 'QPRTLIBL'";
            cmd.Parameters.Add(new Db2Parameter { Value = tag });
            var found = new List<(string Job, int Number)>();
            using (var r = cmd.ExecuteReader())
                while (r.Read()) found.Add((r.GetString(0).Trim(), Convert.ToInt32(r.GetValue(1))));
            foreach (var (job, number) in found)
                TryExec(c, $"CALL QSYS2.QCMDEXC('DLTSPLF FILE(QPRTLIBL) JOB({job}) SPLNBR({number})')");
        }
        if (ex is System.Net.Sockets.SocketException) throw new Skip($"the network print server is not reachable: {ex.Message}");
        throw;
    }
    var mine = sp.ListAsync(new SpooledFileFilter { User = "*CURRENT", UserData = tag }).GetAwaiter().GetResult();
    Equal(1, mine.Count, $"spooled files with user data {tag}");
    var f = mine[0];
    Console.WriteLine($"    {f} status {f.Status}, {f.Pages} page(s), queue {f.OutputQueueLibrary}/{f.OutputQueue}, created {f.CreatedAt}");
    try
    {
        Equal("QPRTLIBL", f.Name, "spooled file name");
        Equal(tag, f.UserData, "user data");
        Check(f.CreatedAt != null, "creation time is reported");
        var data = sp.ReadAllBytesAsync(f).GetAwaiter().GetResult();
        var lines = SpooledFiles.ScsToLines(data, sp.ServerCcsid);
        Console.WriteLine($"    read {data.Length} bytes, {lines.Count} lines; first: {lines.FirstOrDefault(l => l.Trim().Length > 0)?.Trim()}");
        Check(lines.Any(l => l.Contains("QSYS ")), "the library list printout lists QSYS");
        sp.HoldAsync(f).GetAwaiter().GetResult();
        Equal("*HELD", sp.ListAsync(new SpooledFileFilter { User = "*CURRENT", UserData = tag }).GetAwaiter().GetResult().Single().Status, "status after hold");
        sp.ReleaseAsync(f).GetAwaiter().GetResult();
        Check(sp.ListAsync(new SpooledFileFilter { User = "*CURRENT", UserData = tag }).GetAwaiter().GetResult().Single().Status != "*HELD", "status after release");
    }
    finally
    {
        sp.DeleteAsync(f).GetAwaiter().GetResult();
    }
    Equal(0, sp.ListAsync(new SpooledFileFilter { User = "*CURRENT", UserData = tag }).GetAwaiter().GetResult().Count, "spooled files left after delete");
});

Add("rla", "record-level access over DDM: write, read, keyed read, update and delete", () =>
{
    using (var c = Open())
    {
        TryExec(c, $"DROP TABLE {lib}.SSLT_RLA");
        Exec(c, $"CREATE TABLE {lib}.SSLT_RLA (ID INT NOT NULL PRIMARY KEY, NAME VARCHAR(20) NOT NULL, AMT DECIMAL(9, 2), D DATE)");
    }
    try
    {
        using var file = new RecordFile(Cs(), lib, "SSLT_RLA");
        try { file.OpenAsync(RecordFileAccess.ReadWrite).GetAwaiter().GetResult(); }
        catch (System.Net.Sockets.SocketException ex)
        {
            throw new Skip($"the DDM server (port 446) is not reachable: {ex.Message}");
        }
        Console.WriteLine($"    format {file.Format!.Name}, {file.Format.RecordLength} bytes, key {string.Join(",", file.Format.KeyFields.Select(f => f.Name))}");
        foreach (var (id, name, amt) in new[] { (3, "three", 3.30m), (1, "one", 1.10m), (2, "two", 2.20m) })
        {
            var r = file.NewRecord();
            r["ID"] = id; r["NAME"] = name; r["AMT"] = amt;
            if (id == 2) r["D"] = new DateTime(2026, 12, 14);
            file.WriteAsync(r).GetAwaiter().GetResult();
        }
        var ids = new List<int>();
        for (var r = file.ReadFirstAsync().GetAwaiter().GetResult(); r != null; r = file.ReadNextAsync().GetAwaiter().GetResult())
            ids.Add(r.GetValue<int>("ID"));
        Equal("1,2,3", string.Join(",", ids), "keyed sequential read order");
        var two = file.ReadByKeyAsync(2).GetAwaiter().GetResult();
        Check(two != null, "keyed read finds ID 2");
        Equal("two|2.20|2026-12-14", $"{two!["NAME"]}|{two["AMT"]}|{two.GetValue<DateTime>("D"):yyyy-MM-dd}", "fields of ID 2");
        Check(file.ReadByKeyAsync(9).GetAwaiter().GetResult() == null, "missing key gives null");
        var after = file.ReadByKeyAsync(new object?[] { 1 }, KeySearch.After).GetAwaiter().GetResult();
        Equal<int?>(2, after?.GetValue<int>("ID"), "first key after 1");
        two = file.ReadByKeyAsync(2).GetAwaiter().GetResult()!;
        two["NAME"] = "TWO"; two["AMT"] = 22.5m;
        file.UpdateCurrentAsync(two).GetAwaiter().GetResult();
        file.ReadByKeyAsync(3).GetAwaiter().GetResult();
        file.DeleteCurrentAsync().GetAwaiter().GetResult();
        var last = file.ReadLastAsync().GetAwaiter().GetResult();
        Equal<int?>(2, last?.GetValue<int>("ID"), "last record after deleting 3");
        file.CloseAsync().GetAwaiter().GetResult();
        using var c = Open();
        Equal("1:one:1.10|2:TWO:22.50", Scalar(c, $"SELECT LISTAGG(ID || ':' || NAME || ':' || AMT, '|') WITHIN GROUP (ORDER BY ID) FROM {lib}.SSLT_RLA") as string, "rows seen through SQL");
    }
    finally
    {
        using var c = Open();
        TryExec(c, $"DROP TABLE {lib}.SSLT_RLA");
    }
});

// ---------------------------------------------------------------------------

if (argList.Remove("--list"))
{
    foreach (var (name, about, _) in checks) Console.WriteLine($"{name,-10} {about}");
    return 0;
}
if (system == "" || user == "" || password == "" || lib == "")
{
    Console.Error.WriteLine("Set DB2_SYSTEM, DB2_USER, DB2_PASSWORD and DB2_LIBRARY (or pass --env FILE). See README.md.");
    return 2;
}
var unknown = argList.Where(a => checks.All(c => c.Name != a)).ToList();
if (unknown.Count > 0) { Console.Error.WriteLine($"Unknown check(s): {string.Join(", ", unknown)}. Use --list."); return 2; }

int failed = 0, skipped = 0, passed = 0;
foreach (var (name, about, run) in checks.Where(c => argList.Count == 0 || argList.Contains(c.Name)))
{
    Console.WriteLine($"{name}: {about}");
    try
    {
        run();
        passed++;
        Console.WriteLine($"  PASS {name}");
    }
    catch (Skip s)
    {
        skipped++;
        Console.WriteLine($"  SKIP {name}: {s.Message}");
    }
    catch (Exception ex)
    {
        failed++;
        Console.WriteLine($"  FAIL {name}: {(ex is CheckFailed ? ex.Message : ex.ToString())}");
    }
}

using (var c = Open())
{
    foreach (var obj in new[] { "TABLE SSLT_P", "TABLE SSLT_LOB", "TABLE SSLT_K", "TABLE SSLT_RO", "FUNCTION SSLT_WRITE", "FUNCTION SSLT_WRITEN", "PROCEDURE SSLT_PROC", "PROCEDURE SSLT_RS", "TABLE SSLT_PR", "TABLE SSLT_N", "TABLE SSLT_A", "TABLE SSLT_RLA" })
    {
        var parts = obj.Split(' ');
        TryExec(c, $"DROP {parts[0]} {lib}.{parts[1]}");
    }
}

Console.WriteLine($"{passed} passed, {failed} failed, {skipped} skipped");
return failed;

sealed class CheckFailed(string message) : Exception(message);
sealed class Skip(string message) : Exception(message);
