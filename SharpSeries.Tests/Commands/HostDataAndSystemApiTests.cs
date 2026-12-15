using System.Buffers.Binary;
using SharpSeries.Commands;
using SharpSeries.SystemApi;
using static SharpSeries.Tests.HostServer.HostServerSessionBaseTests;

namespace SharpSeries.Tests.Commands;

public class HostDataAndSystemApiTests
{
    [Fact]
    public void TextIsPaddedWithEbcdicBlanks()
    {
        Assert.Equal(Ebcdic("AB   "), HostData.Text("AB", 5));
        Assert.Equal("AB", HostData.ReadText(Ebcdic("AB   ")));
        Assert.Throws<ArgumentException>(() => HostData.Text("ABCDEF", 5));
        Assert.Equal(Ebcdic("MYSPACE   MYLIB     "), HostData.QualifiedName("myspace", "mylib"));
    }

    [Fact]
    public void BinaryIntegersAreBigEndian()
    {
        Assert.Equal(new byte[] { 0x00, 0x00, 0x14, 0x00 }, HostData.Int32(5120));
        Assert.Equal(new byte[] { 0xFF, 0xFE }, HostData.Int16(-2));
        Assert.Equal(-2L, HostData.ReadInt64(HostData.Int64(-2)));
    }

    [Fact]
    public void PackedAndZonedDecimalsRoundTrip()
    {
        Assert.Equal(new byte[] { 0x01, 0x23, 0x45, 0x6F }, HostData.Packed(123.456m, 7, 3));
        Assert.Equal(new byte[] { 0x12, 0x3D }, HostData.Packed(-12.3m, 3, 1));
        Assert.Equal(-12.3m, HostData.ReadPacked(new byte[] { 0x12, 0x3D }, 3, 1));
        Assert.Equal(new byte[] { 0xF0, 0xF1, 0xD2 }, HostData.Zoned(-1.2m, 3, 1));
        Assert.Equal(-1.2m, HostData.ReadZoned(new byte[] { 0xF0, 0xF1, 0xD2 }, 3, 1));
        Assert.Throws<OverflowException>(() => HostData.Packed(1000m, 3, 0));
    }

    [Fact]
    public void ParameterUsageFollowsJtOpenRules()
    {
        Assert.Equal(ParameterUsage.Input, ProgramParameter.Input([1]).Usage);
        Assert.Equal(ParameterUsage.Output, ProgramParameter.Output(4).Usage);
        Assert.Equal(ParameterUsage.InputOutput, ProgramParameter.InputOutput([1], 4).Usage);
        Assert.Equal(ParameterUsage.Null, ProgramParameter.Null().Usage);
        Assert.Equal(10, ProgramParameter.InputOutput(new byte[10], 4).MaxLength);
        Assert.Throws<ArgumentOutOfRangeException>(() => ProgramParameter.Output(0));
    }

    [Fact]
    public void ParsesSystemValueReceiver()
    {
        byte[] r = new byte[64];
        BinaryPrimitives.WriteInt32BigEndian(r, 2);
        BinaryPrimitives.WriteInt32BigEndian(r.AsSpan(4), 12);
        BinaryPrimitives.WriteInt32BigEndian(r.AsSpan(8), 36);
        Ebcdic("QMODEL    C ").CopyTo(r, 12);
        BinaryPrimitives.WriteInt32BigEndian(r.AsSpan(24), 4);
        Ebcdic("9009").CopyTo(r, 28);
        Ebcdic("QCCSID    B ").CopyTo(r, 36);
        BinaryPrimitives.WriteInt32BigEndian(r.AsSpan(48), 4);
        BinaryPrimitives.WriteInt32BigEndian(r.AsSpan(52), 65535);

        var values = SystemValues.Parse(r, 37);
        Assert.Equal("9009", values[0].Text);
        Assert.Equal(65535L, values[1].Integer);
        Assert.False(values[1].IsCharacter);
    }

    [Fact]
    public void UnauthorizedSystemValueThrows()
    {
        byte[] r = new byte[32];
        BinaryPrimitives.WriteInt32BigEndian(r, 1);
        BinaryPrimitives.WriteInt32BigEndian(r.AsSpan(4), 8);
        Ebcdic("QSECURITY  A").CopyTo(r, 8);
        Assert.Throws<CommandException>(() => SystemValues.Parse(r, 37));
    }

    [Fact]
    public void ParsesJobi0100()
    {
        byte[] r = new byte[86];
        Ebcdic("QZRCSRVS  QUSER     123456").CopyTo(r, 8);
        Ebcdic("*ACTIVE   B ").CopyTo(r, 50);
        BinaryPrimitives.WriteInt32BigEndian(r.AsSpan(64), 20);
        var job = JobInfo.Parse(r, 37);
        Assert.Equal("123456/QUSER/QZRCSRVS", job.QualifiedName);
        Assert.Equal(("*ACTIVE", "B", 20), (job.Status, job.Type, job.RunPriority));
    }

    [Fact]
    public void ParsesRcvm0200()
    {
        byte[] r = new byte[5120];
        BinaryPrimitives.WriteInt32BigEndian(r, 200);
        BinaryPrimitives.WriteInt32BigEndian(r.AsSpan(4), 200);
        Ebcdic("       04").CopyTo(r, 12);
        r[21] = 0; r[22] = 0; r[23] = 0x12; r[24] = 0x34;
        Ebcdic("QPADEV0001TOM       654321").CopyTo(r, 55);
        Ebcdic("1261214103000").CopyTo(r, 97);
        BinaryPrimitives.WriteInt32BigEndian(r.AsSpan(152), 5);
        Ebcdic("hello").CopyTo(r, 176);

        var m = MessageQueue.ParseRcvm0200(r, 37)!;
        Assert.Equal("", m.Id);
        Assert.Equal(HostMessageType.Informational, m.Type);
        Assert.Equal("hello", m.Text);
        Assert.Equal(new byte[] { 0, 0, 0x12, 0x34 }, m.Key);
        Assert.Equal("654321/TOM/QPADEV0001", m.SendingJob);
        Assert.Equal(new DateTime(2026, 12, 14, 10, 30, 0), m.SentAt);
    }

    [Fact]
    public void EmptyRcvm0200MeansNoMessage()
    {
        byte[] r = new byte[5120];
        BinaryPrimitives.WriteInt32BigEndian(r, 8);
        Assert.Null(MessageQueue.ParseRcvm0200(r, 37));
    }
}
