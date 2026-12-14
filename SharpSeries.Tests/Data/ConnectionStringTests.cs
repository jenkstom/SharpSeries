using SharpSeries.Data;
using SharpSeries.HostServer;

namespace SharpSeries.Tests.Data;

public class ConnectionStringTests
{
    private static ConnectOptions Options(string cs) => new Db2ConnectionStringBuilder { ConnectionString = cs }.ConnectOptions;

    [Fact]
    public void DefaultsAreSqlNamingTheServerDefaultSchemaAndTheSystemDatabase()
    {
        var b = new Db2ConnectionStringBuilder { ConnectionString = "Server=x;User ID=u;Password=p" };
        Assert.Equal(0, b.Port); // ask the Server Mapper
        Assert.Equal(ConnectOptions.Default, b.ConnectOptions);
    }

    [Theory]
    [InlineData("Naming=System", true)]
    [InlineData("Naming=system", true)]
    [InlineData("Naming=SQL", false)]
    public void NamingIsReadCaseInsensitively(string cs, bool system) => Assert.Equal(system, Options(cs).SystemNaming);

    [Fact]
    public void UnknownNamingIsAnError() => Assert.Throws<ArgumentException>(() => Options("Naming=Dotted"));

    [Theory]
    [InlineData("Default Schema=mylib", "MYLIB")]
    [InlineData("Default Schema='\"MixedCase\"'", "MixedCase")]
    [InlineData("Default Schema=  ", null)]
    public void DefaultSchemaIsUpperCasedUnlessQuoted(string cs, string? expected) => Assert.Equal(expected, Options(cs).DefaultSchema);

    [Fact]
    public void DatabaseAndPortAreRead()
    {
        var b = new Db2ConnectionStringBuilder { ConnectionString = "Database=iasp1;Port=8471" };
        Assert.Equal("iasp1", b.ConnectOptions.DatabaseName);
        Assert.Equal(8471, b.Port);
    }

    [Fact]
    public void ChangeDatabaseIsNotSupported()
    {
        using var connection = new Db2Connection("Server=x;User ID=u;Password=p");
        Assert.Throws<NotSupportedException>(() => connection.ChangeDatabase("OTHER"));
    }

    [Fact]
    public void ServerVersionNeedsAnOpenConnection()
    {
        using var connection = new Db2Connection("Server=x;User ID=u;Password=p");
        Assert.Throws<InvalidOperationException>(() => connection.ServerVersion);
    }

    [Fact]
    public void BadNamingFailsOpenBeforeConnecting()
    {
        using var connection = new Db2Connection("Server=203.0.113.1;User ID=u;Password=p;Naming=Dotted");
        Assert.Throws<ArgumentException>(() => connection.Open());
    }
}
