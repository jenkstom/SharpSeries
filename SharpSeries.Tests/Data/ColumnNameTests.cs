using SharpSeries.Data;
using SharpSeries.Tests.HostServer;

namespace SharpSeries.Tests.Data;

/// <summary>
/// Reading result columns by name (<see cref="Db2DataReader.GetOrdinal"/> and the string
/// indexer) against <see cref="FakeDatabaseServer"/>.
/// </summary>
[Collection("Session timing")]
public class ColumnNameTests
{
    private static async Task<(Db2Connection, Db2DataReader)> OpenReaderAsync(FakeDatabaseServer server)
    {
        server.Blocks.Enqueue(new RowBlock(new[] { 42 }));
        var connection = await DatabaseFlowTests.OpenAsync(server);
        var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT AMOUNT FROM T";
        var reader = (Db2DataReader)cmd.ExecuteReader();
        Assert.True(reader.Read());
        return (connection, reader);
    }

    [Fact]
    public async Task ColumnIsFoundByItsExactName()
    {
        using var server = new FakeDatabaseServer { ColumnName = "AMOUNT" };
        var (connection, reader) = await OpenReaderAsync(server);
        using (connection)
        using (reader)
        {
            Assert.Equal(0, reader.GetOrdinal("AMOUNT"));
            Assert.Equal(42, reader["AMOUNT"]);
        }
    }

    [Theory]
    [InlineData("amount")]
    [InlineData("Amount")]
    public async Task NameLookupFallsBackToIgnoringCase(string name)
    {
        using var server = new FakeDatabaseServer { ColumnName = "AMOUNT" };
        var (connection, reader) = await OpenReaderAsync(server);
        using (connection)
        using (reader)
        {
            Assert.Equal(0, reader.GetOrdinal(name));
            Assert.Equal(42, reader[name]);
        }
    }

    [Fact]
    public async Task BlankPaddingTheServerSendsIsNotPartOfTheName()
    {
        using var server = new FakeDatabaseServer { ColumnName = "AMOUNT    " };
        var (connection, reader) = await OpenReaderAsync(server);
        using (connection)
        using (reader)
        {
            Assert.Equal("AMOUNT", reader.GetName(0));
            Assert.Equal(42, reader["AMOUNT"]);
        }
    }

    [Fact]
    public async Task UnknownNameThrowsIndexOutOfRange()
    {
        using var server = new FakeDatabaseServer { ColumnName = "AMOUNT" };
        var (connection, reader) = await OpenReaderAsync(server);
        using (connection)
        using (reader)
        {
            var ex = Assert.Throws<IndexOutOfRangeException>(() => reader.GetOrdinal("PRICE"));
            Assert.Contains("PRICE", ex.Message);
            Assert.Throws<IndexOutOfRangeException>(() => reader["PRICE"]);
        }
    }
}
