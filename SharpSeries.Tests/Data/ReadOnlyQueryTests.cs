using SharpSeries.Data;

namespace SharpSeries.Tests.Data;

public class ReadOnlyQueryTests
{
    [Theory]
    [InlineData("SELECT * FROM T")]
    [InlineData("  select n from t;")]
    [InlineData("(SELECT 1 FROM SYSIBM.SYSDUMMY1) UNION (SELECT 2 FROM SYSIBM.SYSDUMMY1)")]
    [InlineData("VALUES CURRENT DATE")]
    [InlineData("WITH X AS (SELECT 1 A FROM SYSIBM.SYSDUMMY1) SELECT * FROM X")]
    [InlineData("-- report\nSELECT 1 FROM SYSIBM.SYSDUMMY1")]
    [InlineData("/* header */ SELECT 1 FROM SYSIBM.SYSDUMMY1")]
    [InlineData("SELECT 'DELETE FROM T; DROP TABLE T' FROM SYSIBM.SYSDUMMY1")]
    [InlineData("SELECT \"FINAL TABLE (\" FROM T")]
    [InlineData("SELECT * FROM T -- ; DELETE FROM T")]
    public void QueriesAreAllowed(string sql) => Assert.True(Db2Command.IsReadOnlyQuery(sql));

    [Theory]
    [InlineData("UPDATE T SET N = 1")]
    [InlineData("DELETE FROM T")]
    [InlineData("INSERT INTO T VALUES 1")]
    [InlineData("MERGE INTO T USING S ON 1=1 WHEN MATCHED THEN DELETE")]
    [InlineData("CALL LIB.PROC()")]
    [InlineData("DROP TABLE T")]
    [InlineData("SELECT * FROM T; DELETE FROM T")]
    [InlineData("SELECT * FROM FINAL TABLE (INSERT INTO T VALUES (1))")]
    [InlineData("select * from new table(update t set n = 1)")]
    [InlineData("WITH X AS (SELECT * FROM OLD TABLE (DELETE FROM T)) SELECT * FROM X")]
    [InlineData("/* SELECT */ DELETE FROM T")]
    [InlineData("SET SCHEMA X")]
    [InlineData("")]
    public void StatementsThatMayChangeDataAreRefused(string sql) => Assert.False(Db2Command.IsReadOnlyQuery(sql));
}
