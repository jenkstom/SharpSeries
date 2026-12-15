using System.Data;
using System.Data.Common;
using SharpSeries.Data;

namespace SharpSeries.Tests.Data;

public class AdapterAndSchemaTests
{
    [Fact]
    public void FactoryCreatesAdaptersAndBuilders()
    {
        var f = Db2ProviderFactory.Instance;
        Assert.True(f.CanCreateDataAdapter);
        Assert.True(f.CanCreateCommandBuilder);
        Assert.IsType<Db2DataAdapter>(f.CreateDataAdapter());
        Assert.IsType<Db2CommandBuilder>(f.CreateCommandBuilder());
    }

    [Theory]
    [InlineData("Name", "\"Name\"")]
    [InlineData("A\"B", "\"A\"\"B\"")]
    public void QuotesIdentifiersBothWays(string plain, string quoted)
    {
        var b = new Db2CommandBuilder();
        Assert.Equal(quoted, b.QuoteIdentifier(plain));
        Assert.Equal(plain, b.UnquoteIdentifier(quoted));
    }

    [Theory]
    [InlineData("proc", null, "PROC")]
    [InlineData("lib.proc", "LIB", "PROC")]
    [InlineData("LIB/PROC", "LIB", "PROC")]
    [InlineData("\"MyLib\".\"My.Proc\"", "MyLib", "My.Proc")]
    public void SplitsProcedureNames(string text, string? schema, string name)
        => Assert.Equal((schema, name), Db2CommandBuilder.SplitName(text));

    [Fact]
    public void StaticCollectionsNeedNoServer()
    {
        using var c = new Db2Connection("Server=x;User ID=u;Password=p");
        var collections = c.GetSchema();
        var names = collections.Rows.Cast<DataRow>().Select(r => (string)r[0]).ToList();
        Assert.Contains("Tables", names);
        Assert.Contains("ForeignKeys", names);
        Assert.Equal("?", c.GetSchema(DbMetaDataCollectionNames.DataSourceInformation).Rows[0][DbMetaDataColumnNames.ParameterMarkerFormat]);
        Assert.Contains(c.GetSchema("DataTypes").Rows.Cast<DataRow>(), r => (string)r["TypeName"] == "DECFLOAT");
        Assert.Equal(3, c.GetSchema("Restrictions").Rows.Cast<DataRow>().Count(r => (string)r[0] == "Columns"));
        Assert.Throws<ArgumentException>(() => c.GetSchema("Nope"));
        Assert.Throws<InvalidOperationException>(() => c.GetSchema("Tables"));
    }

    [Fact]
    public void ConnectionStringHasEnlist()
    {
        Assert.True(new Db2ConnectionStringBuilder().Enlist);
        Assert.False(new Db2ConnectionStringBuilder { ConnectionString = "Enlist=false" }.Enlist);
    }
}
