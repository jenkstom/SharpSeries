using System.Buffers.Binary;
using System.Data;
using SharpSeries.HostServer;
using static SharpSeries.Tests.HostServer.HostServerSessionBaseTests;

namespace SharpSeries.Tests.HostServer;

/// <summary>
/// Byte-level golden tests for database requests, derived from JTOpen
/// DBSQLRequestDS / JDServerRowCache.fetch().
/// </summary>
public class DatabaseRequestGoldenTests
{
    [Fact]
    public void FetchRequestMatchesJtopenLayout()
    {
        byte[] buffer = new byte[HostServerConnectionManager.FetchPacketLength];
        HostServerConnectionManager.WriteFetch(buffer, rpbId: 7, blockingFactor: 64, out int length);

        byte[] expected = Concat(
            new byte[] { 0x00, 0x00, 0x00, 0x3A },   // total length 58
            new byte[] { 0x00, 0x00 },               // header ID
            new byte[] { 0xE0, 0x04 },               // server ID: database
            new byte[] { 0x00, 0x00, 0x00, 0x00 },   // CS instance
            new byte[] { 0x00, 0x00, 0x00, 0x01 },   // correlation
            new byte[] { 0x00, 0x14 },               // template length 20
            new byte[] { 0x18, 0x0B },               // ReqRep ID: fetch
            new byte[] { 0xF6, 0x00, 0x00, 0x00 },   // ORS: return data, message ID, first/second-level text, result data, SQLCA
            new byte[] { 0x00, 0x00, 0x00, 0x00 },   // reserved
            new byte[] { 0x00, 0x01 },               // return ORS handle
            new byte[] { 0x00, 0x01 },               // fill ORS handle
            new byte[] { 0x00, 0x00 },               // based-on ORS handle
            new byte[] { 0x00, 0x07 },               // RPB handle
            new byte[] { 0x00, 0x00 },               // parameter marker descriptor handle
            new byte[] { 0x00, 0x02 },               // parameter count
            new byte[] { 0x00, 0x00, 0x00, 0x08, 0x38, 0x0E, 0x00, 0x00 },             // scroll option NEXT
            new byte[] { 0x00, 0x00, 0x00, 0x0A, 0x38, 0x0C, 0x00, 0x00, 0x00, 0x40 }); // blocking factor 64

        Assert.Equal(58, length);
        Assert.Equal(expected, buffer);
    }

    [Fact]
    public void DeleteRpbMatchesJtopenLayout()
    {
        byte[] buffer = new byte[40];
        HostServerConnectionManager.WriteDeleteRpb(buffer, rpbId: 9);

        byte[] expected = Concat(
            new byte[] { 0x00, 0x00, 0x00, 0x28 },   // total length 40
            new byte[] { 0x00, 0x00, 0xE0, 0x04 },   // header ID, server ID: database
            new byte[] { 0x00, 0x00, 0x00, 0x00 },   // CS instance
            new byte[] { 0x00, 0x00, 0x00, 0x01 },   // correlation
            new byte[] { 0x00, 0x14, 0x1D, 0x02 },   // template length 20, ReqRep ID: delete RPB
            new byte[] { 0x00, 0x00, 0x00, 0x00 },   // ORS: nothing, so the server sends no reply
            new byte[] { 0x00, 0x00, 0x00, 0x00 },   // reserved
            new byte[] { 0x00, 0x01, 0x00, 0x01 },   // return / fill ORS handles
            new byte[] { 0x00, 0x00, 0x00, 0x09 },   // based-on ORS handle, RPB handle
            new byte[] { 0x00, 0x00, 0x00, 0x00 });  // descriptor handle, parameter count 0

        Assert.Equal(expected, buffer);
    }

    [Fact]
    public void PrepareAndExecuteSendsUtf16Text()
    {
        const string sql = "INSERT INTO T VALUES ('Zoë ✓')";
        byte[] buffer = new byte[QueryExecutor.StatementBufferSize(sql)];
        QueryExecutor.WritePrepareAndExecute(buffer, 3, sql, "S000003", out int length);

        int sqlBlock = 40 + 20; // header + statement name block
        Assert.Equal(0x3831, BinaryPrimitives.ReadUInt16BigEndian(buffer.AsSpan(sqlBlock + 4, 2)));
        Assert.Equal(13488, BinaryPrimitives.ReadUInt16BigEndian(buffer.AsSpan(sqlBlock + 6, 2)));
        Assert.Equal(sql, FakeDatabaseServer.ReadExtendedSqlText(buffer.AsSpan(0, length).ToArray()));
        Assert.Equal(length, BinaryPrimitives.ReadInt32BigEndian(buffer.AsSpan(0, 4)));
    }

    [Fact]
    public void LongStatementsFitTheirBuffer()
    {
        string sql = "SELECT * FROM T WHERE A IN (" + string.Join(",", Enumerable.Range(0, 20_000)) + ")";
        Assert.True(sql.Length > 100_000);

        byte[] buffer = new byte[QueryExecutor.StatementBufferSize(sql)];
        QueryExecutor.WritePrepareAndExecute(buffer, 1, sql, "S000001", out int length);
        QueryExecutor.WritePrepareRequest(buffer, 1, sql, "S000001", out int prepareLength);

        Assert.True(length <= buffer.Length && prepareLength <= buffer.Length);
    }

    [Theory]
    [InlineData(0, 0, HostServerConnectionManager.BlockEnd.More)]
    [InlineData(2, 10, HostServerConnectionManager.BlockEnd.More)]          // warning
    [InlineData(1, 100, HostServerConnectionManager.BlockEnd.Last)]
    [InlineData(2, 701, HostServerConnectionManager.BlockEnd.Last)]
    [InlineData(2, 700, HostServerConnectionManager.BlockEnd.LastAndCursorClosed)]
    [InlineData(2, -204, HostServerConnectionManager.BlockEnd.Error)]
    public void BlockEndFollowsJtopenReturnCodes(int errorClass, int returnCode, HostServerConnectionManager.BlockEnd expected)
    {
        Assert.Equal(expected, HostServerConnectionManager.ClassifyBlockEnd(errorClass, returnCode));
    }

    [Theory]
    [InlineData(4, 256)]
    [InlineData(2048, 128)]
    [InlineData(1_000_000, 1)]
    [InlineData(0, 256)]
    public void BlockingFactorScalesWithRowSize(int rowSize, int expected)
    {
        Assert.Equal(expected, HostServerConnectionManager.BlockingFactorFor(rowSize));
    }

    [Theory]
    [InlineData(IsolationLevel.ReadUncommitted, "CHG")]
    [InlineData(IsolationLevel.ReadCommitted, "CS")]
    [InlineData(IsolationLevel.Unspecified, "CS")]
    [InlineData(IsolationLevel.RepeatableRead, "ALL")]
    [InlineData(IsolationLevel.Serializable, "RR")]
    public void IsolationLevelsMapToCommitmentControlLevels(IsolationLevel level, string expected)
    {
        Assert.Equal(expected, HostServerConnectionManager.MapIsolationLevel(level));
    }

    [Fact]
    public void SnapshotIsolationIsRejected()
    {
        Assert.Throws<NotSupportedException>(() => HostServerConnectionManager.MapIsolationLevel(IsolationLevel.Snapshot));
    }

    [Fact]
    public void ConnectSetsIsoDatesSuperExtendedFormatsLobThresholdAndNaming()
    {
        byte[] buffer = HostServerConnectionManager.WriteConnectAttributes(ConnectOptions.Default);

        byte[] expected = Concat(
            new byte[] { 0x00, 0x00, 0x00, 0x51 },   // total length 81
            new byte[] { 0x00, 0x00, 0xE0, 0x04 },   // header ID, server ID: database
            new byte[] { 0x00, 0x00, 0x00, 0x00 },   // CS instance
            new byte[] { 0x00, 0x00, 0x00, 0x01 },   // correlation
            new byte[] { 0x00, 0x14, 0x1F, 0x80 },   // template length 20, ReqRep ID: set SQL attributes
            new byte[] { 0xE1, 0x00, 0x00, 0x00 },   // ORS: return data, message ID, first-level text, server attributes
            new byte[] { 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00 }, // reserved, return/fill ORS handles 1
            new byte[] { 0x00, 0x00, 0x00, 0x05 },   // descriptor handle, parameter count 5
            new byte[] { 0x00, 0x00, 0x00, 0x08, 0x38, 0x07, 0x00, 0x05 },  // date format: ISO
            new byte[] { 0x00, 0x00, 0x00, 0x08, 0x38, 0x09, 0x00, 0x02 },  // time format: ISO
            new byte[] { 0x00, 0x00, 0x00, 0x07, 0x38, 0x21, 0xF2 },        // super extended data formats
            new byte[] { 0x00, 0x00, 0x00, 0x0A, 0x38, 0x22, 0x00, 0xF0, 0x00, 0x00 }, // LOB threshold 15728640
            new byte[] { 0x00, 0x00, 0x00, 0x08, 0x38, 0x0C, 0x00, 0x00 }); // naming: SQL

        Assert.Equal(expected, buffer);
    }

    [Fact]
    public void ReadOnlyConnectRunsUnderCommitmentControl()
    {
        byte[] buffer = HostServerConnectionManager.WriteConnectAttributes(new ConnectOptions { ReadOnly = true });
        Assert.Contains((ushort)0x380E, CodePoints(buffer, buffer.Length));
        Assert.Equal(new byte[] { 0x00, 0x02 }, buffer[^2..]); // *CS
    }

    [Fact]
    public void ClientSupportFollowsTheServerRelease()
    {
        Assert.Equal(0xF6000000u, HostServerConnectionManager.ClientSupportFor("V7R5M0"));
        Assert.Equal(0xF6000000u, HostServerConnectionManager.ClientSupportFor("V7R6M0"));
        Assert.Equal(0xF2000000u, HostServerConnectionManager.ClientSupportFor("V7R4M0"));
        Assert.Equal(0xF2000000u, HostServerConnectionManager.ClientSupportFor("V7R1M0"));
        Assert.Equal(0xE0000000u, HostServerConnectionManager.ClientSupportFor("V6R1M0"));
        Assert.Equal(0xC0000000u, HostServerConnectionManager.ClientSupportFor("V5R3M0"));
        Assert.Equal(0x80000000u, HostServerConnectionManager.ClientSupportFor("V5R2M0"));
        Assert.Null(HostServerConnectionManager.ClientSupportFor(null));
        Assert.Null(HostServerConnectionManager.ClientSupportFor("garbage"));
    }

    [Fact]
    public void ClientSupportRequestCarriesOnlyThatAttribute()
    {
        byte[] buffer = HostServerConnectionManager.WriteClientSupport(0xF2000000);
        Assert.Equal(new ushort[] { 0x3825 }, CodePoints(buffer, buffer.Length));
        Assert.Equal(new byte[] { 0xF2, 0x00, 0x00, 0x00 }, buffer[^4..]);
    }

    /// <summary>Code points of the LL/CP parameters following the 40-byte header and template.</summary>
    internal static List<ushort> CodePoints(byte[] packet, int length)
    {
        var cps = new List<ushort>();
        for (int offset = 40; offset + 6 <= length;)
        {
            int ll = BinaryPrimitives.ReadInt32BigEndian(packet.AsSpan(offset, 4));
            cps.Add(BinaryPrimitives.ReadUInt16BigEndian(packet.AsSpan(offset + 4, 2)));
            offset += ll;
        }
        return cps;
    }

    [Fact]
    public void CreateRpbNamesOnlyTheStatementAndCursor()
    {
        byte[] buffer = new byte[256];
        QueryExecutor.WriteCreateRpb(buffer, rpbId: 3, "S000003", "C000003", out int length);

        byte[] Name(ushort cp, string name) => Concat(
            new byte[] { 0x00, 0x00, 0x00, 0x14 }, new[] { (byte)(cp >> 8), (byte)cp },
            new byte[] { 0x00, 0x25, 0x00, 0x0A },                  // CCSID 37, length 10
            SharpSeries.Encoding.CcsidConverter.GetBytes(37, name.PadRight(10)));

        byte[] expected = Concat(
            new byte[] { 0x00, 0x00, 0x00, 0x50 },   // total length 80
            new byte[] { 0x00, 0x00, 0xE0, 0x04 },   // header ID, server ID: database
            new byte[] { 0x00, 0x00, 0x00, 0x00 },   // CS instance
            new byte[] { 0x00, 0x00, 0x00, 0x01 },   // correlation
            new byte[] { 0x00, 0x14, 0x1D, 0x00 },   // template length 20, ReqRep ID: create RPB
            new byte[] { 0x00, 0x00, 0x00, 0x00 },   // ORS: nothing, so no reply (as JTOpen's syncRPB)
            new byte[] { 0x00, 0x00, 0x00, 0x00 },   // reserved
            new byte[] { 0x00, 0x00, 0x00, 0x00 },   // return / fill ORS handles: none, no reply
            new byte[] { 0x00, 0x00, 0x00, 0x03 },   // based-on ORS handle, RPB handle
            new byte[] { 0x00, 0x00, 0x00, 0x02 },   // descriptor handle, parameter count 2
            Name(0x3806, "S000003"),
            Name(0x380B, "C000003"));

        Assert.Equal(expected, buffer.AsSpan(0, length).ToArray());
    }

    [Fact]
    public void PrepareSendsNoSqlPackage()
    {
        byte[] buffer = new byte[QueryExecutor.StatementBufferSize("SELECT 1 FROM SYSIBM.SYSDUMMY1")];
        QueryExecutor.WritePrepareRequest(buffer, rpbId: 3, "SELECT 1 FROM SYSIBM.SYSDUMMY1", "S000003", out int length);

        Assert.Equal(6, BinaryPrimitives.ReadUInt16BigEndian(buffer.AsSpan(38, 2)));
        Assert.Equal(new ushort[] { 0x3806, 0x3831, 0x3812, 0x380A, 0x3809, 0x3829 }, CodePoints(buffer, length));
        Assert.Equal(length, BinaryPrimitives.ReadInt32BigEndian(buffer.AsSpan(0, 4)));
    }

    [Fact]
    public void CancelNamesTheServerJobRunningTheStatement()
    {
        byte[] buffer = new byte[128];
        HostServerConnectionManager.WriteCancel(buffer, "QZDASOINITQUSER     046869", out int length);
        byte[] expected = Concat(
            new byte[] { 0x00, 0x00, 0x00, 0x4C },   // total length 76
            new byte[] { 0x00, 0x00, 0xE0, 0x04 },   // header ID, server ID: database
            new byte[] { 0x00, 0x00, 0x00, 0x00 },   // CS instance
            new byte[] { 0x00, 0x00, 0x00, 0x01 },   // correlation
            new byte[] { 0x00, 0x14, 0x18, 0x18 },   // template length 20, ReqRep ID: cancel
            new byte[] { 0x80, 0x00, 0x00, 0x00 },   // ORS: return data
            new byte[12],                            // reserved, handles
            new byte[] { 0x00, 0x00, 0x00, 0x01 },   // descriptor handle, parameter count 1
            new byte[] { 0x00, 0x00, 0x00, 0x24, 0x38, 0x26, 0x00, 0x25, 0x00, 0x1A }, // LL 36, job identifier, CCSID 37, length 26
            SharpSeries.Encoding.CcsidConverter.GetBytes(37, "QZDASOINITQUSER     046869"));
        Assert.Equal(expected, buffer.AsSpan(0, length).ToArray());
    }

    [Fact]
    public void ConnectSendsSystemNamingDefaultSchemaAndDatabase()
    {
        byte[] packet = HostServerConnectionManager.WriteConnectAttributes(new ConnectOptions(SystemNaming: true, DefaultSchema: "MYLIB", DatabaseName: "iasp1"));

        Assert.Equal(packet.Length, BinaryPrimitives.ReadInt32BigEndian(packet.AsSpan(0, 4)));
        Assert.Equal(7, BinaryPrimitives.ReadUInt16BigEndian(packet.AsSpan(38, 2)));
        Assert.Equal(new ushort[] { 0x3807, 0x3809, 0x3821, 0x3822, 0x380C, 0x380F, 0x3826 }, CodePoints(packet, packet.Length));
        Assert.Equal(new byte[] { 0x00, 0x01 }, packet.AsSpan(79, 2).ToArray()); // naming: system

        byte[] schema = Concat(
            new byte[] { 0x00, 0x00, 0x00, 0x0F, 0x38, 0x0F, 0x00, 0x25, 0x00, 0x05 }, // LL 15, CCSID 37, length 5
            SharpSeries.Encoding.CcsidConverter.GetBytes(37, "MYLIB"));
        Assert.Equal(schema, packet.AsSpan(81, schema.Length).ToArray());

        byte[] rdb = Concat(
            new byte[] { 0x00, 0x00, 0x00, 0x1A, 0x38, 0x26, 0x00, 0x25 },             // LL 26, CCSID 37
            SharpSeries.Encoding.CcsidConverter.GetBytes(37, "IASP1".PadRight(18)));
        Assert.Equal(rdb, packet.AsSpan(81 + schema.Length).ToArray());
    }

    [Fact]
    public void DatabaseNamesLongerThan18CharactersAreRefused()
    {
        Assert.Throws<ArgumentException>(() =>
            HostServerConnectionManager.WriteConnectAttributes(new ConnectOptions(DatabaseName: new string('X', 19))));
    }
}
