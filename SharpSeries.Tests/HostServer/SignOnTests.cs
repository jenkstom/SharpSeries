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
    // generatePwdTokenForPasswordLevel4 / generateSha512Substitute) with the JDK calls it
    // makes: PBKDF2WithHmacSHA512 reads the PBEKeySpec password as UTF-8, not UTF-16.
    [Fact]
    public void Level4TokenAndSubstituteMatchJtopen()
    {
        Assert.Equal(
            "52a77e51d6ec1f6420f2e62e0633faa4d7945bc742d322e9ad27b8f8739c7d327a9874980529dbb0d58512e01cbe3ad951b973e7b40a7e8f385be51f515e6421",
            Convert.ToHexStringLower(PasswordSubstitute.Level4Token("testuser", "Secr3t pass")));
        Assert.Equal(
            "ecc63f9d1d5cd7f2b984a18035235cd65f85372d27f0a6515bdc6345a48f9467249a9e1d0f704d8d9f8f38f19b792320d4be3d5dc2bf5af1394426d61ac6b36d",
            Convert.ToHexStringLower(PasswordSubstitute.Sha512("TESTUSER", "Secr3t pass", ClientSeed, ServerSeed)));
        // A password shorter than four characters is blank-padded in the salt.
        Assert.Equal(
            "cc1d42062aed3bde2f8675c43af957d418889110ef26a3a4bd91f09da0d99cbbc026a70141f3ec19af4254f2adef03dd525bea73f0fb4d8f0594d66c372032c1",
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
