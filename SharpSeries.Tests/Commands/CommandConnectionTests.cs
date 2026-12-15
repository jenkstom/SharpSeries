using System.Buffers.Binary;
using SharpSeries.Commands;
using SharpSeries.SystemApi;
using SharpSeries.Tests.HostServer;
using static SharpSeries.Tests.HostServer.FakeRemoteCommandServer;
using static SharpSeries.Tests.HostServer.HostServerSessionBaseTests;

namespace SharpSeries.Tests.Commands;

/// <summary>End-to-end tests of <see cref="CommandConnection"/> and the system APIs against a fake remote command server.</summary>
public class CommandConnectionTests
{
    private static string CommandText(byte[] request)
        => System.Text.Encoding.BigEndianUnicode.GetString(request, 31, request.Length - 31);

    private static byte[] FailedCommand() => MessagesReply(0x8002, 0x0400,
        Message1107("CPD0030", "02", 30, "Command NOSUCH in library *LIBL not found.", "Cause: not found.", []),
        Message1107("CPF0006", "15", 30, "Errors occurred in command.", "", []));

    [Fact]
    public async Task RunsCommandsAfterSigningOnAndExchangingAttributes()
    {
        using var server = new FakeRemoteCommandServer();
        server.Handler = r => CommandText(r).StartsWith("NOSUCH") ? FailedCommand() : MessagesReply(0x8002, 0);

        await using var conn = new CommandConnection(server.ConnectionString);
        var ok = await conn.RunCommandAsync("CRTDTAARA DTAARA(LIB/SSLTA) TYPE(*CHAR)");
        Assert.True(ok.Success);
        Assert.Empty(ok.Messages);
        Assert.Equal(12, conn.DataStreamLevel);

        var failed = conn.RunCommand("NOSUCH");
        Assert.False(failed.Success);
        Assert.Equal(0x0400, failed.ReturnCode);
        Assert.Equal(["CPD0030", "CPF0006"], failed.Messages.Select(m => m.Id));

        var ids = server.Requests.Select(ReqRep).ToList();
        Assert.Equal(new ushort[] { 0x7001, 0x7002, 0x1001, 0x1002, 0x1002 }, ids);
        Assert.Equal("CRTDTAARA DTAARA(LIB/SSLTA) TYPE(*CHAR)", CommandText(server.CommandRequests[0]));
    }

    [Fact]
    public async Task ThrowOnFailureRaisesCommandExceptionWithMessages()
    {
        using var server = new FakeRemoteCommandServer { Handler = _ => FailedCommand() };
        await using var conn = new CommandConnection(server.ConnectionString) { ThrowOnFailure = true };

        var ex = await Assert.ThrowsAsync<CommandException>(() => conn.RunCommandAsync("NOSUCH"));
        Assert.Equal("CPF0006", ex.MessageId);
        Assert.Equal(2, ex.Messages.Count);
        Assert.Contains("Errors occurred in command.", ex.Message);
    }

    [Fact]
    public async Task ProtocolErrorDropsTheSession()
    {
        using var server = new FakeRemoteCommandServer { Handler = _ => Reply(0x8002, 0x0201, []) };
        await using var conn = new CommandConnection(server.ConnectionString);

        var ex = await Assert.ThrowsAsync<CommandException>(() => conn.RunCommandAsync("DSPLIB"));
        Assert.Equal(0x0201, ex.ReturnCode);
        Assert.False(conn.Session.CanBeReused);
    }

    [Fact]
    public async Task CallsProgramsAndReturnsOutput()
    {
        using var server = new FakeRemoteCommandServer
        {
            Handler = r => Reply(0x8003, 0, Concat([0, 0], Int32(16), Int16(0x1103), Int32(4), Int16(12), Int32(42))),
        };
        await using var conn = new CommandConnection(server.ConnectionString);

        var result = await conn.CallProgramAsync("mylib", "mypgm", [ProgramParameter.Input(HostData.Text("X", 1)), ProgramParameter.Output(4)]);
        Assert.True(result.Success);
        Assert.Null(result.OutputData[0]);
        Assert.Equal(42, HostData.ReadInt32(result.GetOutput(1)));

        byte[] request = server.CommandRequests.Single();
        Assert.Equal(Ebcdic("MYPGM     MYLIB     "), request.AsSpan(20, 20).ToArray());
    }

    [Fact]
    public async Task FailedProgramCallReturnsMessagesFromTheFailureReply()
    {
        using var server = new FakeRemoteCommandServer
        {
            Handler = _ => MessagesReply(0x9003, 0x0500, Message1107("MCH3401", "15", 40, "Cannot resolve to object NOPGM.", "", Ebcdic("NOPGM"))),
        };
        await using var conn = new CommandConnection(server.ConnectionString);

        var result = await conn.CallProgramAsync("QSYS", "NOPGM", [ProgramParameter.Output(4)]);
        Assert.False(result.Success);
        Assert.Equal("MCH3401", Assert.Single(result.Messages).Id);
        Assert.Null(result.OutputData[0]);
        Assert.Throws<InvalidOperationException>(() => result.GetOutput(0));
        Assert.True(conn.Session.CanBeReused);
    }

    [Fact]
    public async Task CallsServiceProgramWithIntegerReturn()
    {
        using var server = new FakeRemoteCommandServer
        {
            // Output of QZRUCLSP: error code (8), return value + errno (8), then the procedure's output parameter.
            Handler = _ => Reply(0x8003, 0, Concat([0, 0],
                Int32(20), Int16(0x1103), Int32(8), Int16(12), new byte[8],
                Int32(20), Int16(0x1103), Int32(8), Int16(12), Int32(7), Int32(0),
                Int32(16), Int16(0x1103), Int32(4), Int16(12), Int32(99))),
        };
        await using var conn = new CommandConnection(server.ConnectionString);

        var result = await conn.CallServiceProgramAsync("MYLIB", "MYSRV", "calc",
            [ProgramParameter.Input(HostData.Int32(6), ParameterPassing.ByValue), ProgramParameter.Output(4)], ServiceProgramReturnFormat.Integer);

        Assert.True(result.Success);
        Assert.Equal(7, result.ReturnValue);
        Assert.Equal(0, result.Errno);
        Assert.Equal(99, HostData.ReadInt32(result.GetOutput(1)));
        Assert.Equal(Ebcdic("QZRUCLSP  QSYS      "), server.CommandRequests.Single().AsSpan(20, 20).ToArray());
    }

    [Fact]
    public async Task ConcurrentCallsOnOneConnectionAreSerialized()
    {
        using var server = new FakeRemoteCommandServer { Handler = _ => MessagesReply(0x8002, 0) };
        await using var conn = new CommandConnection(server.ConnectionString);
        await conn.OpenAsync();

        var results = await Task.WhenAll(Enumerable.Range(0, 8).Select(i => conn.RunCommandAsync($"CMD{i}")));
        Assert.All(results, r => Assert.True(r.Success));
        Assert.Equal(8, server.CommandRequests.Count);
    }

    [Fact]
    public async Task SystemValueIsReadThroughQwcrsval()
    {
        using var server = new FakeRemoteCommandServer
        {
            Handler = r =>
            {
                byte[] receiver = new byte[16384];
                BinaryPrimitives.WriteInt32BigEndian(receiver, 1);
                BinaryPrimitives.WriteInt32BigEndian(receiver.AsSpan(4), 8);
                Ebcdic("QDATE     C ").CopyTo(receiver, 8);
                BinaryPrimitives.WriteInt32BigEndian(receiver.AsSpan(20), 7);
                Ebcdic("1261214").CopyTo(receiver, 24);
                return Reply(0x8003, 0, Concat([0, 0], Int32(12 + 31), Int16(0x1103), Int32(16384), Int16(12), receiver.AsSpan(0, 31).ToArray()));
            },
        };
        await using var conn = new CommandConnection(server.ConnectionString);

        var value = await SystemValues.GetAsync(conn, "qdate");
        Assert.Equal(("QDATE", true, "1261214"), (value.Name, value.IsCharacter, value.Text));
        byte[] request = server.CommandRequests.Single();
        Assert.Equal(Ebcdic("QWCRSVAL  QSYS      "), request.AsSpan(20, 20).ToArray());
    }

    [Fact]
    public async Task FailedApiThrowsCommandException()
    {
        using var server = new FakeRemoteCommandServer
        {
            Handler = _ => MessagesReply(0x8003, 0x0501, Message1107("CPF9801", "15", 40, "Object SSLTUS in library X not found.", "", [])),
        };
        await using var conn = new CommandConnection(server.ConnectionString);

        var ex = await Assert.ThrowsAsync<CommandException>(() => new UserSpace(conn, "X", "SSLTUS").ReadAsync(0, 10));
        Assert.Equal("CPF9801", ex.MessageId);
    }
}
