using SharpSeries.Commands;
using SharpSeries.HostServer;
using static SharpSeries.Tests.HostServer.FakeRemoteCommandServer;
using static SharpSeries.Tests.HostServer.HostServerSessionBaseTests;

namespace SharpSeries.Tests.HostServer;

/// <summary>
/// Byte-level golden tests for remote command server requests and replies, hand-derived
/// from JTOpen's RCExchangeAttributesRequestDataStream, RCRunCommandRequestDataStream,
/// RCCallProgramRequestDataStream, RemoteCommandImplRemote.parseMessages and
/// AS400ImplRemote.parseMessage.
/// </summary>
public class RemoteCommandGoldenTests
{
    private static byte[] Header(int length, ushort templateLength, ushort reqRep) => Concat(
        Int32(length), [0x00, 0x00], [0xE0, 0x08], [0, 0, 0, 0], [0, 0, 0, 0], Int16(templateLength), Int16(reqRep));

    [Fact]
    public void ExchangeAttributesCarriesCcsidNlvAndVersion()
    {
        byte[] expected = Concat(
            Header(34, 14, 0x1001),
            [0x00, 0x00, 0x00, 0x25],   // CCSID 37
            [0xF2, 0xF9, 0xF2, 0xF4],   // NLV "2924" as EBCDIC digits
            [0x00, 0x00, 0x00, 0x01],   // client version 1
            [0x00, 0x00]);              // data stream level 0
        Assert.Equal(expected, RemoteCommandExecutor.BuildExchangeAttributes(37, "2924"));
    }

    [Theory]
    [InlineData("292")]
    [InlineData("29a4")]
    public void ExchangeAttributesRejectsBadNlv(string nlv)
        => Assert.Throws<ArgumentException>(() => RemoteCommandExecutor.BuildExchangeAttributes(37, nlv));

    [Fact]
    public void ExchangeAttributesReplyGivesCcsidAndLevel()
    {
        byte[] reply = Reply(0x8001, 0, Concat(Int32(273), new byte[8], Int16(11)));
        var parsed = RemoteCommandExecutor.ParseExchangeAttributesReply(reply);
        Assert.Equal((0, 273, 11), (parsed.ReturnCode, parsed.Ccsid, parsed.DataStreamLevel));
    }

    [Fact]
    public void RunCommandAtLevel10AndLaterSendsUtf16WithCcsid()
    {
        byte[] text = System.Text.Encoding.BigEndianUnicode.GetBytes("DSPLIB");
        byte[] expected = Concat(
            Header(43, 1, 0x1002),
            [0x06],                      // message count: all, extended format (level 11+)
            Int32(22), Int16(0x1104),    // LL = 10 + text, CP
            Int32(1200),                 // text CCSID
            text);
        Assert.Equal(expected, RemoteCommandExecutor.BuildRunCommand("DSPLIB", 12, MessageOption.All, 37));
    }

    [Fact]
    public void RunCommandBeforeLevel10SendsJobCcsidText()
    {
        byte[] expected = Concat(
            Header(33, 1, 0x1002),
            [0x00],                      // "all" is not supported below level 7: up to 10
            Int32(12), Int16(0x1101),
            Ebcdic("DSPLIB"));
        Assert.Equal(expected, RemoteCommandExecutor.BuildRunCommand("DSPLIB", 5, MessageOption.All, 37));
    }

    [Theory]
    [InlineData(MessageOption.UpTo10, 6, 0)]
    [InlineData(MessageOption.All, 6, 0)]
    [InlineData(MessageOption.All, 7, 2)]
    [InlineData(MessageOption.UpTo10, 10, 3)]
    [InlineData(MessageOption.All, 10, 4)]
    [InlineData(MessageOption.UpTo10, 11, 5)]
    [InlineData(MessageOption.All, 12, 6)]
    [InlineData(MessageOption.None, 12, 1)]
    public void MessageCountFollowsDataStreamLevel(MessageOption option, int level, byte expected)
        => Assert.Equal(expected, RemoteCommandExecutor.MessageCountFor(option, level));

    [Fact]
    public void CallProgramEncodesEachParameterUsage()
    {
        var parameters = new[]
        {
            ProgramParameter.Input([0x01, 0x02, 0x00, 0x00]),
            ProgramParameter.Output(8),
            ProgramParameter.InputOutput([0x40, 0x40], 4),
            ProgramParameter.Null(),
        };
        byte[] expected = Concat(
            Header(95, 23, 0x1003),
            Ebcdic("MYPGM     "), Ebcdic("MYLIB     "),
            [0x06], Int16(4),
            // Input: trailing zeros dropped, buffer length 4, usage 11.
            Int32(14), Int16(0x1103), Int32(4), Int16(11), [0x01, 0x02],
            // Output: no data, buffer length 8, usage 22.
            Int32(12), Int16(0x1103), Int32(8), Int16(22),
            // Input/output: buffer length 4, usage 33 (level 5+).
            Int32(14), Int16(0x1103), Int32(4), Int16(33), [0x40, 0x40],
            // Null: usage 255.
            Int32(12), Int16(0x1103), Int32(0), Int16(255));
        Assert.Equal(expected, RemoteCommandExecutor.BuildCallProgram("mylib", "mypgm", parameters, 12, MessageOption.All, 37));
    }

    [Fact]
    public void CallProgramBeforeLevel6SendsNullAsInputAndInOutAs13()
    {
        byte[] packet = RemoteCommandExecutor.BuildCallProgram("L", "P", [ProgramParameter.Null(), ProgramParameter.InputOutput([1], 2)], 4, MessageOption.UpTo10, 37);
        Assert.Equal(Int16(1), packet.AsSpan(53, 2).ToArray());
        Assert.Equal(Int16(13), packet.AsSpan(65, 2).ToArray());
    }

    [Fact]
    public void CallProgramRejectsLongNames()
        => Assert.Throws<ArgumentException>(() => RemoteCommandExecutor.BuildCallProgram("LIB", "PROGRAMNAME1", [], 12, MessageOption.All, 37));

    [Fact]
    public void ParsesExtendedMessages()
    {
        byte[] reply = MessagesReply(0x8002, 0x0400,
            Message1107("CPF9801", "15", 40, "Object SSLTX in library TOM not found.", "Cause . . : The object was not found.", Ebcdic("SSLTX     TOM       "), key: [0, 0, 0, 9]),
            Message1107("CPF0001", "15", 30, "Error found on CHKOBJ command.", "", Array.Empty<byte>()));

        Assert.Equal(0x0400, RemoteCommandExecutor.GetReturnCode(reply));
        var messages = RemoteCommandExecutor.ParseMessages(reply, 37);
        Assert.Equal(2, messages.Count);
        var m = messages[0];
        Assert.Equal("CPF9801", m.Id);
        Assert.Equal(HostMessageType.Escape, m.Type);
        Assert.Equal(40, m.Severity);
        Assert.Equal("Object SSLTX in library TOM not found.", m.Text);
        Assert.Equal("Cause . . : The object was not found.", m.SecondLevelText);
        Assert.Equal(Ebcdic("SSLTX     TOM       "), m.SubstitutionData);
        Assert.Equal("QCPFMSG", m.MessageFile);
        Assert.Equal("QSYS", m.MessageLibrary);
        Assert.Equal(new byte[] { 0, 0, 0, 9 }, m.Key);
        Assert.Equal("CPF0001", messages[1].Id);
        Assert.Equal("", messages[1].SecondLevelText);
    }

    [Fact]
    public void ParsesLevel10Messages()
    {
        byte[] content = Concat(
            Int32(37), Int32(65535), Int16(0),
            Field(Ebcdic("01")), Field(Ebcdic("CPC2102")), Field(Ebcdic("QCPFMSG   ")), Field(Ebcdic("QSYS      ")),
            Field(Ebcdic("Library SSLTLIB created.")), Field(Ebcdic("SSLTLIB   ")), Field(Ebcdic("Help text")));
        byte[] reply = MessagesReply(0x8002, 0, Block(0x1106, content));

        var m = Assert.Single(RemoteCommandExecutor.ParseMessages(reply, 37));
        Assert.Equal(("CPC2102", HostMessageType.Completion, 0), (m.Id, m.Type, m.Severity));
        Assert.Equal("Library SSLTLIB created.", m.Text);
        Assert.Equal("Help text", m.SecondLevelText);
        Assert.Equal(Ebcdic("SSLTLIB   "), m.SubstitutionData);
        Assert.Null(m.Key);
    }

    [Fact]
    public void ParsesLegacyMessages()
    {
        byte[] content = Concat(
            Ebcdic("CPD0030"), Ebcdic("02"), Int16(30), Ebcdic("QCPFMSG   "), Ebcdic("QSYS      "),
            Int16(3), Int16(17), [0xC1, 0xC2, 0xC3], Ebcdic("Command not found"));
        byte[] reply = MessagesReply(0x8002, 0x0400, Block(0x1102, content));

        var m = Assert.Single(RemoteCommandExecutor.ParseMessages(reply, 37));
        Assert.Equal(("CPD0030", HostMessageType.Diagnostic, 30), (m.Id, m.Type, m.Severity));
        Assert.Equal("Command not found", m.Text);
        Assert.Equal(new byte[] { 0xC1, 0xC2, 0xC3 }, m.SubstitutionData);
        Assert.Null(m.SecondLevelText);
    }

    [Fact]
    public void TruncatedMessageIsRejected()
    {
        byte[] reply = MessagesReply(0x8002, 0x0400, Message1107("CPF9801", "15", 40, "x", "y", []));
        Array.Resize(ref reply, reply.Length - 3);
        Assert.Throws<InvalidDataException>(() => RemoteCommandExecutor.ParseMessages(reply, 37));
    }

    [Fact]
    public void CallProgramOutputSkipsInputParametersAndZeroFills()
    {
        var parameters = new[] { ProgramParameter.Input([1]), ProgramParameter.Output(6), ProgramParameter.InputOutput([9, 9], 3) };
        byte[] reply = Reply(0x8003, 0, Concat(
            [0x00, 0x00],
            Int32(15), Int16(0x1103), Int32(6), Int16(12), [0xAA, 0xBB, 0xCC],
            Int32(15), Int16(0x1103), Int32(3), Int16(33), [0x01, 0x02, 0x03]));

        var output = RemoteCommandExecutor.ParseCallProgramOutput(reply, parameters);
        Assert.Null(output[0]);
        Assert.Equal(new byte[] { 0xAA, 0xBB, 0xCC, 0, 0, 0 }, output[1]);
        Assert.Equal(new byte[] { 1, 2, 3 }, output[2]);
    }

    [Fact]
    public void CallProgramOutputIsDecompressedForUsage22()
    {
        var parameters = new[] { ProgramParameter.Output(9) };
        // "AB", then 0x1B literal, then "CD" repeated 3 times.
        byte[] compressed = [0x41, 0x42, 0x1B, 0x1B, 0x1B, 0x43, 0x44, 0x00, 0x03];
        byte[] reply = Reply(0x8003, 0, Concat([0x00, 0x00], Int32(12 + compressed.Length), Int16(0x1103), Int32(9), Int16(22), compressed));

        var output = RemoteCommandExecutor.ParseCallProgramOutput(reply, parameters);
        Assert.Equal(new byte[] { 0x41, 0x42, 0x1B, 0x43, 0x44, 0x43, 0x44, 0x43, 0x44 }, output[0]);
    }

    [Fact]
    public void DecompressionRejectsOverflow()
    {
        byte[] destination = new byte[3];
        Assert.Throws<InvalidDataException>(() => RemoteCommandExecutor.DecompressRle([0x1B, 0x00, 0x00, 0x00, 0x02], destination));
    }

    [Fact]
    public void ServiceProgramParametersFollowQzruclsp()
    {
        var list = CommandConnection.BuildServiceProgramParameters("mylib", "mysrv", "addOne",
            [ProgramParameter.Input(SharpSeries.Commands.HostData.Int32(5), ParameterPassing.ByValue), ProgramParameter.Output(4)],
            ServiceProgramReturnFormat.Integer, 12, 37);

        Assert.Equal(9, list.Count);
        Assert.Equal(Ebcdic("MYSRV     MYLIB     "), list[0].InputData);
        Assert.Equal(Concat(Ebcdic("addOne"), [0x00]), list[1].InputData);
        Assert.Equal(Int32(3), list[2].InputData);                       // integer + errno
        Assert.Equal(Concat(Int32(1), Int32(2)), list[3].InputData);     // by value, by reference
        Assert.Equal(Int32(2), list[4].InputData);
        Assert.Equal(8, list[5].OutputLength);                           // error code
        Assert.Equal(8, list[6].OutputLength);                           // return value + errno
    }
}
