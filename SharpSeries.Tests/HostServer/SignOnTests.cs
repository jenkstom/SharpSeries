using System.Buffers.Binary;
using SharpSeries.Data;
using SharpSeries.HostServer;
using SharpSeries.Security;

namespace SharpSeries.Tests.HostServer;

/// <summary>Password substitutes, the start-server request and sign-on errors.</summary>
public class SignOnTests
{
    private static readonly byte[] ClientSeed = { 1, 2, 3, 4, 5, 6, 7, 8 };
    private static readonly byte[] ServerSeed = { 11, 12, 13, 14, 15, 16, 17, 18 };

    // Vectors computed independently from JTOpen's algorithm (AS400ImplRemote
    // generatePwdTokenForPasswordLevel4 / generateSha512Substitute) with Python hashlib.
    [Fact]
    public void Level4TokenAndSubstituteMatchJtopen()
    {
        Assert.Equal(
            "4a80f09dae4962bff669a3c162e242f3efcffc64843965575659c6ee7a7310a99f576ad924a39a9c4d69fe4b17fe529b9191c72c2737f887a528029968a5bd37",
            Convert.ToHexStringLower(PasswordSubstitute.Level4Token("testuser", "Secr3t pass")));
        Assert.Equal(
            "5edc92e0ec7f91f24991b78a5e32f0352e0d3e3eb612e31b7bc84c2250d530bdf8da721e58afef7f8c1b4063974e71f64d4765e2fbf45d48d8349369b6c9cae9",
            Convert.ToHexStringLower(PasswordSubstitute.Sha512("TESTUSER", "Secr3t pass", ClientSeed, ServerSeed)));
        // A password shorter than four characters is blank-padded in the salt.
        Assert.Equal(
            "f193c7d893de786a4dcfd0c18d1e960b39662c95cb8c0ca408745ab36112ee0c37cc215fa8e81899dcb6bc59a2db65d0f92695b12a365825e384429c3218f016",
            Convert.ToHexStringLower(PasswordSubstitute.Level4Token("AB", "xy")));
    }

    [Theory]
    [InlineData(0, 1, 8)]
    [InlineData(2, 3, 20)]
    [InlineData(3, 3, 20)]
    [InlineData(4, 7, 64)]
    public void StartServerRequestCarriesTheSubstituteForThePasswordLevel(int level, byte type, int length)
    {
        var packet = HostServerSessionBase.BuildStartServerRequest(0xE004, "tom", "secret", ClientSeed, ServerSeed, level, null);
        Assert.Equal(packet.Length, BinaryPrimitives.ReadInt32BigEndian(packet));
        Assert.Equal(0x7002, BinaryPrimitives.ReadUInt16BigEndian(packet.AsSpan(18)));
        Assert.Equal(type, packet[20]);
        Assert.Equal(6 + length, BinaryPrimitives.ReadInt32BigEndian(packet.AsSpan(22)));
        Assert.Equal(0x1105, BinaryPrimitives.ReadUInt16BigEndian(packet.AsSpan(26)));
        int user = 28 + length;
        Assert.Equal(16, BinaryPrimitives.ReadInt32BigEndian(packet.AsSpan(user)));
        Assert.Equal(0x1104, BinaryPrimitives.ReadUInt16BigEndian(packet.AsSpan(user + 4)));
        Assert.Equal(user + 16, packet.Length);
    }

    [Fact]
    public void AdditionalFactorFollowsTheUserIdInUtf8()
    {
        var packet = HostServerSessionBase.BuildStartServerRequest(0xE004, "TOM", "secret", ClientSeed, ServerSeed, 4, "123456");
        int at = 28 + 64 + 16;
        Assert.Equal(16, BinaryPrimitives.ReadInt32BigEndian(packet.AsSpan(at)));
        Assert.Equal(0x112F, BinaryPrimitives.ReadUInt16BigEndian(packet.AsSpan(at + 4)));
        Assert.Equal(1208, BinaryPrimitives.ReadInt32BigEndian(packet.AsSpan(at + 6)));
        Assert.Equal("123456", System.Text.Encoding.UTF8.GetString(packet, at + 10, 6));
        Assert.Equal(at + 16, packet.Length);
    }

    [Fact]
    public void PasswordsTheLevelCannotCarryAreRefusedBeforeSending()
    {
        var ex = Assert.Throws<Db2AuthenticationException>(() =>
            HostServerSessionBase.BuildStartServerRequest(0xE004, "TOM", "averylongpassword", ClientSeed, ServerSeed, 0, null));
        Assert.Equal(Db2AuthenticationFailure.PasswordNotValid, ex.Reason);
        ex = Assert.Throws<Db2AuthenticationException>(() =>
            HostServerSessionBase.BuildStartServerRequest(0xE004, "TOM", "*star", ClientSeed, ServerSeed, 4, null));
        Assert.Equal(Db2AuthenticationFailure.PasswordNotValid, ex.Reason);
        ex = Assert.Throws<Db2AuthenticationException>(() =>
            HostServerSessionBase.BuildStartServerRequest(0xE004, "ELEVENCHARS", "x", ClientSeed, ServerSeed, 4, null));
        Assert.Equal(Db2AuthenticationFailure.UserIdNotValid, ex.Reason);
    }

    [Theory]
    [InlineData(0x0003000B, Db2AuthenticationFailure.PasswordIncorrect)]
    [InlineData(0x0003000C, Db2AuthenticationFailure.PasswordIncorrectNextAttemptDisables)]
    [InlineData(0x0003000D, Db2AuthenticationFailure.PasswordExpired)]
    [InlineData(0x00020001, Db2AuthenticationFailure.UserIdUnknown)]
    [InlineData(0x00020002, Db2AuthenticationFailure.UserIdDisabled)]
    [InlineData(0x00030010, Db2AuthenticationFailure.NoPassword)]
    [InlineData(0x00050004, Db2AuthenticationFailure.ExitProgramDenied)]
    [InlineData(0x00099999, Db2AuthenticationFailure.Other)]
    public void ReturnCodesMapToReasons(int code, Db2AuthenticationFailure reason)
    {
        var ex = Db2AuthenticationException.FromReturnCode(code, "TOM");
        Assert.Equal(reason, ex.Reason);
        Assert.Equal(code, ex.ReturnCode);
        Assert.Equal("28000", ex.SqlState);
        Assert.Contains($"0x{code:X8}", ex.Message);
    }
}
