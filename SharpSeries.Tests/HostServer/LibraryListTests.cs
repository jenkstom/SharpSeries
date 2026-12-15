using System.Buffers.Binary;
using SharpSeries.Data;
using SharpSeries.Encoding;
using SharpSeries.HostServer;

namespace SharpSeries.Tests.HostServer;

/// <summary>The Libraries connection string key and the Add Library List request, after JTOpen's JDLibraryList.</summary>
public class LibraryListTests
{
    private static string Describe(LibraryList? list)
        => list == null ? "" : string.Join(",", list.Names.Zip(list.Indicators, (n, i) => $"{i}:{n}"));

    [Theory]
    [InlineData("applib", "C:APPLIB")]
    [InlineData("applib, utillib;more", "C:APPLIB,L:UTILLIB,L:MORE")]
    [InlineData("A *LIBL B", "F:A,L:B")]
    [InlineData("A,B,C,*LIBL,D", "F:C,F:B,F:A,L:D")]
    [InlineData("*LIBL,D,E", "L:D,L:E")]
    [InlineData("\"MixedLib\",x", "C:\"MixedLib\",L:X")]
    [InlineData("", "")]
    [InlineData(" , ", "")]
    public void IndicatorsFollowJtopen(string libraries, string expected)
        => Assert.Equal(expected, Describe(LibraryList.Parse(libraries)));

    [Fact]
    public void DefaultSchemaNotInTheListIsAddedAtItsFront()
    {
        Assert.Equal("C:SCH,L:A", Describe(LibraryList.Parse("A", "SCH")));
        Assert.Equal("C:A,L:SCH", Describe(LibraryList.Parse("A SCH", "SCH")));
        Assert.Equal("C:SCH", Describe(LibraryList.Parse("", "SCH")));
    }

    [Fact]
    public void LongNamesAreRejected() => Assert.Throws<ArgumentException>(() => LibraryList.Parse("ABCDEFGHIJK"));

    [Fact]
    public void ConnectionStringSetsTheListAndTheDefaultSchema()
    {
        var options = new Db2ConnectionStringBuilder { ConnectionString = "Libraries=applib,*LIBL" }.ConnectOptions;
        Assert.Equal("F:APPLIB", Describe(options.Libraries));
        Assert.Equal("APPLIB", options.DefaultSchema); // SQL naming: the first library

        var system = new Db2ConnectionStringBuilder { ConnectionString = "Libraries=applib;Naming=System" }.ConnectOptions;
        Assert.Null(system.DefaultSchema); // system naming resolves through the list itself

        var explicitSchema = new Db2ConnectionStringBuilder { ConnectionString = "Libraries=applib;Default Schema=other" }.ConnectOptions;
        Assert.Equal("OTHER", explicitSchema.DefaultSchema);
        Assert.Equal("C:OTHER,L:APPLIB", Describe(explicitSchema.Libraries));

        Assert.Null(new Db2ConnectionStringBuilder { ConnectionString = "Server=x" }.ConnectOptions.Libraries);
    }

    [Fact]
    public void AddLibraryListRequestMatchesJtopenLayout()
    {
        byte[] request = HostServerConnectionManager.WriteAddLibraryList(LibraryList.Parse("AB,*LIBL,C")!);

        Assert.Equal(request.Length, BinaryPrimitives.ReadInt32BigEndian(request));
        Assert.Equal(0xE005, BinaryPrimitives.ReadUInt16BigEndian(request.AsSpan(6)));   // native database server
        Assert.Equal(20, BinaryPrimitives.ReadUInt16BigEndian(request.AsSpan(16)));      // template length
        Assert.Equal(0x180C, BinaryPrimitives.ReadUInt16BigEndian(request.AsSpan(18)));  // Add Library List

        int p = 40;
        Assert.Equal(6 + 4 + 3 + 2 + 3 + 1, BinaryPrimitives.ReadInt32BigEndian(request.AsSpan(p)));
        Assert.Equal(0x3813, BinaryPrimitives.ReadUInt16BigEndian(request.AsSpan(p + 4)));
        Assert.Equal(37, BinaryPrimitives.ReadUInt16BigEndian(request.AsSpan(p + 6)));   // CCSID
        Assert.Equal(2, BinaryPrimitives.ReadUInt16BigEndian(request.AsSpan(p + 8)));    // count
        Assert.Equal(CcsidConverter.GetBytes(37, "F"), request.AsSpan(p + 10, 1).ToArray());
        Assert.Equal(2, BinaryPrimitives.ReadUInt16BigEndian(request.AsSpan(p + 11)));
        Assert.Equal(CcsidConverter.GetBytes(37, "AB"), request.AsSpan(p + 13, 2).ToArray());
        Assert.Equal(CcsidConverter.GetBytes(37, "L"), request.AsSpan(p + 15, 1).ToArray());
        Assert.Equal(1, BinaryPrimitives.ReadUInt16BigEndian(request.AsSpan(p + 16)));
        Assert.Equal(CcsidConverter.GetBytes(37, "C"), request.AsSpan(p + 18, 1).ToArray());
        Assert.Equal(p + 19, request.Length);
    }
}
