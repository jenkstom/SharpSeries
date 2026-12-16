using System.Buffers.Binary;
using System.Security.Cryptography;
using SharpSeries.Encoding;
using SharpSeries.HostServer;
using SharpSeries.Logging;
using SharpSeries.Network;

namespace SharpSeries.RecordAccess;

/// <summary>
/// A connection to the IBM i DDM server (QRWTLSTN, port 446): exchanges server
/// attributes, signs on with a password substitute and carries DSS request/reply chains.
/// </summary>
internal sealed class DdmSession : IDisposable
{
    private readonly HostServerStream _stream = new();
    private ushort _correlation;

    /// <summary>The security mechanism the server accepted (6 DES or 8 SHA-1).</summary>
    public ushort SecurityMechanism { get; private set; }

    public bool IsAlive => _stream.IsAlive;

    /// <summary>The next correlation ID (1..0x7FFF).</summary>
    public ushort NextCorrelation()
    {
        _correlation = (ushort)(_correlation >= 0x7FFF ? 1 : _correlation + 1);
        return _correlation;
    }

    public async Task ConnectAsync(string host, int port, TlsOptions? tls, string user, string password, CancellationToken ct)
    {
        Db2Logger.Trace($"[DDM] Connecting to {host}:{port}");
        await _stream.ConnectAsync(host, port, tls, ct).ConfigureAwait(false);

        // EXCSAT: the server answers with its own attributes. A connection closed before
        // this first reply is nearly always a firewall or proxy that accepts the port but
        // does not forward it, or a DDM server that is not started.
        List<byte[]> reply;
        try
        {
            reply = await ExchangeAsync(new[] { DdmProtocol.BuildExcsat(NextCorrelation()) }, ct).ConfigureAwait(false);
        }
        catch (IOException ex)
        {
            throw new IOException($"The DDM server at {host}:{port} closed the connection before its first reply. " +
                $"Check that port {port} reaches the IBM i (a firewall or proxy may accept it without forwarding it) " +
                "and that the DDM server is started (STRTCPSVR SERVER(*DDM)).", ex);
        }
        Expect(reply, DdmProtocol.EXCSATRD, "EXCSAT");

        string paddedUser = user.Trim().ToUpperInvariant().PadRight(10)[..10];
        byte[] userEbcdic = CcsidConverter.GetBytes(37, paddedUser);
        byte[] clientSeed = NewClientSeed();

        // ACCSEC: try the SHA-1 substitute; the server answers with the mechanisms it
        // supports when it wants another (DES on QPWDLVL 0/1 systems).
        ushort secmec = DdmProtocol.SecmecStrongPassword;
        byte[]? serverSeed = null;
        for (int attempt = 0; attempt < 2 && serverSeed == null; attempt++)
        {
            reply = await ExchangeAsync(new[] { DdmProtocol.BuildAccsec(NextCorrelation(), secmec, clientSeed) }, ct).ConfigureAwait(false);
            var accsecrd = Expect(reply, DdmProtocol.ACCSECRD, "ACCSEC");
            var offered = new List<ushort>();
            foreach (var (cp, data) in DdmProtocol.ParseParameters(accsecrd))
            {
                if (cp == DdmProtocol.SECTKN && data.Length >= 8) serverSeed = data.AsSpan(0, 8).ToArray();
                else if (cp == DdmProtocol.SECCHKCD && data.Length > 0 && data[0] != 0)
                    throw new RecordAccessException($"The DDM server refused the sign-on request: {SecurityCheckText(data[0])} (security check code 0x{data[0]:X2}).",
                        codePoint: DdmProtocol.ACCSECRD, securityCheckCode: data[0]);
                else if (cp == DdmProtocol.SECMEC)
                    for (int i = 0; i + 1 < data.Length; i += 2) offered.Add(BinaryPrimitives.ReadUInt16BigEndian(data.AsSpan(i)));
            }
            if (serverSeed != null) break;
            ushort next = offered.Contains(DdmProtocol.SecmecSubstitutePassword) ? DdmProtocol.SecmecSubstitutePassword
                : offered.Contains(DdmProtocol.SecmecStrongPassword) ? DdmProtocol.SecmecStrongPassword : (ushort)0;
            if (next == 0 || next == secmec)
                throw new RecordAccessException(
                    $"The DDM server does not support a password substitute sign-on (it offered security mechanism(s) {string.Join(", ", offered)}).",
                    codePoint: DdmProtocol.ACCSECRD);
            secmec = next;
        }
        if (serverSeed == null)
            throw new RecordAccessException("The DDM server did not send a security token.", codePoint: DdmProtocol.ACCSECRD);
        SecurityMechanism = secmec;

        byte[] substitute = secmec == DdmProtocol.SecmecSubstitutePassword
            ? DesSubstitute(userEbcdic, password, clientSeed, serverSeed)
            : Sha1Substitute(paddedUser, password, clientSeed, serverSeed);
        reply = await ExchangeAsync(new[] { DdmProtocol.BuildSecchk(NextCorrelation(), secmec, userEbcdic, substitute) }, ct, redact: true).ConfigureAwait(false);
        var secchkrd = Expect(reply, DdmProtocol.SECCHKRD, "SECCHK");
        int code = -1;
        foreach (var (cp, data) in DdmProtocol.ParseParameters(secchkrd))
            if (cp == DdmProtocol.SECCHKCD && data.Length > 0) code = data[0];
        if (code != 0)
            throw new RecordAccessException($"DDM sign-on failed: {SecurityCheckText(code)} (security check code 0x{code:X2}).",
                codePoint: DdmProtocol.SECCHKRD, securityCheckCode: code);
        Db2Logger.Debug($"[DDM] Signed on to {host} with security mechanism {secmec}");
    }

    /// <summary>
    /// An 8-byte client seed for ACCSEC. The DDM server rejects a seed whose first byte is
    /// high (0xE7 and up on V7R5: ACCSECRD with SECCHKCD 0x0B, "security token not valid"),
    /// so the first byte is zero, as in JTOpen, whose seed is the time in milliseconds.
    /// </summary>
    internal static byte[] NewClientSeed()
    {
        byte[] seed = new byte[8];
        RandomNumberGenerator.Fill(seed.AsSpan(1));
        return seed;
    }

    internal static string SecurityCheckText(int code) => code switch
    {
        0x0B => "the security token is not valid",
        0x0E => "the password has expired",
        0x0F => "the password is not valid",
        0x10 => "the password is missing",
        0x12 => "the user ID is missing",
        0x13 => "the user ID is not valid",
        0x14 => "the user profile is revoked",
        0x15 => "the new password is not valid",
        _ => "the server rejected the user ID or password",
    };

    /// <summary>
    /// Sends DSSs (already chained by their flags) and returns the reply chain: every
    /// DSS up to and including the first without the chained flag.
    /// </summary>
    public async Task<List<byte[]>> ExchangeAsync(IReadOnlyList<byte[]> requests, CancellationToken ct, bool redact = false)
    {
        int total = requests.Sum(r => r.Length);
        var buffer = new byte[total];
        int o = 0;
        foreach (var r in requests) { r.CopyTo(buffer, o); o += r.Length; }
        await _stream.WriteAsync(buffer, ct, redact).ConfigureAwait(false);

        var replies = new List<byte[]>();
        while (true)
        {
            var dss = await ReceiveDssAsync(ct).ConfigureAwait(false);
            replies.Add(dss);
            if ((dss[3] & DdmProtocol.FlagChained) == 0) break;
        }
        return replies;
    }

    /// <summary>Reads one DSS, joining continuation segments when the length's high bit is set.</summary>
    private async Task<byte[]> ReceiveDssAsync(CancellationToken ct)
    {
        var header = new byte[6];
        await ReadExactAsync(header, ct).ConfigureAwait(false);
        if (header[2] != 0xD0)
            throw new RecordAccessException($"The DDM server sent a reply that is not a DSS (0x{header[2]:X2}).");
        int ll = BinaryPrimitives.ReadUInt16BigEndian(header);
        bool continued = (ll & 0x8000) != 0;
        int first = ll & 0x7FFF;
        if (first < 6) throw new RecordAccessException($"The DDM server sent a DSS of length {first}.");
        using var ms = new MemoryStream();
        ms.Write(header);
        var body = new byte[first - 6];
        await ReadExactAsync(body, ct).ConfigureAwait(false);
        ms.Write(body);
        while (continued)
        {
            var lenBytes = new byte[2];
            await ReadExactAsync(lenBytes, ct).ConfigureAwait(false);
            int segment = BinaryPrimitives.ReadUInt16BigEndian(lenBytes);
            continued = segment == 0xFFFF;
            int dataLength = (continued ? 0x7FFF : segment) - 2;
            if (dataLength < 0) throw new RecordAccessException($"The DDM server sent a continuation of length {segment}.");
            var data = new byte[dataLength];
            await ReadExactAsync(data, ct).ConfigureAwait(false);
            ms.Write(data);
        }
        return ms.ToArray();
    }

    private async Task ReadExactAsync(byte[] buffer, CancellationToken ct)
    {
        int read = 0;
        while (read < buffer.Length)
        {
            int n = await _stream.ReadAsync(buffer.AsMemory(read), ct).ConfigureAwait(false);
            if (n == 0) throw new IOException("The DDM server closed the connection.");
            read += n;
        }
    }

    /// <summary>
    /// The first object of the reply chain when it has the expected code point; else the
    /// DDM error reply as an exception.
    /// </summary>
    internal static byte[] Expect(List<byte[]> reply, ushort codePoint, string request)
    {
        var objects = DdmProtocol.ParseObjects(reply[0].AsSpan(6));
        if (objects.Count > 0 && objects[0].CodePoint == codePoint) return objects[0].Data;
        throw ErrorFrom(reply, request);
    }

    /// <summary>Builds an exception from an error reply chain (S38MSGRM or a DDM reply message).</summary>
    internal static RecordAccessException ErrorFrom(IEnumerable<byte[]> reply, string request)
    {
        foreach (var dss in reply)
        {
            foreach (var obj in DdmProtocol.ParseObjects(dss.AsSpan(6)))
            {
                if (obj.CodePoint == DdmProtocol.S38MSGRM)
                {
                    var m = DdmProtocol.ParseMessage(obj.Data);
                    if (m.Severity == 0 && m.Id is null) continue;
                    return new RecordAccessException($"{request} failed: {m.Id}: {m.Text}".TrimEnd(' ', ':'), m.Id, obj.CodePoint);
                }
                if (obj.CodePoint is DdmProtocol.S38IOFB or DdmProtocol.S38BUF) continue;
                return new RecordAccessException($"{request} failed: the DDM server replied {ReplyName(obj.CodePoint)} (0x{obj.CodePoint:X4}).", codePoint: obj.CodePoint);
            }
        }
        return new RecordAccessException($"{request} failed: the DDM server sent an unexpected reply.");
    }

    internal static string ReplyName(ushort cp) => cp switch
    {
        0x1232 => "AGNPRMRM (permanent agent error)",
        0x1254 => "CMDCHKRM (command check)",
        0x1250 => "CMDNSPRM (command not supported)",
        0x1256 => "DCLNAMRM (declared name not valid)",
        0x1245 => "PRCCNVRM (conversation protocol error)",
        0x1251 => "PRMNSPRM (parameter not supported)",
        0x1233 => "RSCLMTRM (resource limit reached)",
        0x124C => "SYNTAXRM (data stream syntax error)",
        0x1252 => "VALNSPRM (parameter value not supported)",
        0x1443 => "EXCSATRD",
        0x14AC => "ACCSECRD",
        0x1219 => "SECCHKRD",
        _ => "an unexpected reply",
    };

    /// <summary>DES password substitute (QPWDLVL 0 and 1): upper case, at most 10 characters.</summary>
    internal static byte[] DesSubstitute(byte[] userEbcdic, string password, byte[] clientSeed, byte[] serverSeed)
    {
        string upper = password.ToUpperInvariant();
        if (upper.Length > 10) upper = upper[..10];
        if (upper.Length > 0 && char.IsDigit(upper[0])) upper = "Q" + upper;
        if (upper.Length > 10) upper = upper[..10];
        byte[] passEbcdic = CcsidConverter.GetBytes(37, upper.PadRight(10));
        return SharpSeries.Security.DesPasswordEncryptor.EncryptPasswordDES(userEbcdic, passEbcdic, clientSeed, serverSeed);
    }

    /// <summary>SHA-1 password substitute (QPWDLVL 2 and 3), as for the host servers.</summary>
    internal static byte[] Sha1Substitute(string paddedUser, string password, byte[] clientSeed, byte[] serverSeed)
    {
        byte[] user = System.Text.Encoding.BigEndianUnicode.GetBytes(paddedUser);
        byte[] pass = System.Text.Encoding.BigEndianUnicode.GetBytes(password.TrimEnd());
        byte[] token = SHA1.HashData([.. user, .. pass]);
        byte[] sequence = { 0, 0, 0, 0, 0, 0, 0, 1 };
        return SHA1.HashData([.. token, .. serverSeed, .. clientSeed, .. user, .. sequence]);
    }

    public void Dispose() => _stream.Dispose();
}
