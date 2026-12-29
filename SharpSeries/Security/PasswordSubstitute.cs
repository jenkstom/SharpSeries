using System.Security.Cryptography;
using System.Text;

namespace SharpSeries.Security;

/// <summary>
/// The password substitutes the host servers accept at sign-on, by the server's password
/// level (QPWDLVL), ported from JTOpen's AS400ImplRemote: DES for levels 0 and 1, SHA-1
/// for 2 and 3, and PBKDF2/SHA-512 for level 4. The password itself never crosses the wire.
/// </summary>
internal static class PasswordSubstitute
{
    /// <summary>The 8-byte sequence number the host servers always use.</summary>
    private static readonly byte[] Sequence = { 0, 0, 0, 0, 0, 0, 0, 1 };

    /// <summary>The user ID as the substitutes use it: upper case, blank-padded to 10.</summary>
    internal static string PadUser(string user) => (user.ToUpperInvariant() + "          ")[..10];

    /// <summary>
    /// The encryption type byte of the start-server request (1 DES, 3 SHA-1, 7 SHA-512) and
    /// the substitute for <paramref name="passwordLevel"/>.
    /// </summary>
    internal static (byte EncryptionType, byte[] Substitute) For(int passwordLevel, string user, string password, byte[] clientSeed, byte[] serverSeed)
    {
        if (passwordLevel < 2) return (1, Des(user, password, clientSeed, serverSeed));
        if (passwordLevel < 4) return (3, Sha1(user, password, clientSeed, serverSeed));
        return (7, Sha512(user, password, clientSeed, serverSeed));
    }

    internal static byte[] Des(string user, string password, byte[] clientSeed, byte[] serverSeed)
    {
        byte[] userBytes = SharpSeries.Encoding.CcsidConverter.GetBytes(37, PadUser(user));
        // Passwords are at most 10 characters and upper case; one starting with a digit
        // gets a leading Q, as for a user profile name.
        string upper = password.ToUpperInvariant();
        if (upper.Length > 0 && char.IsDigit(upper[0])) upper = "Q" + upper;
        if (upper.Length > 10)
            throw new ArgumentException("The server's password level (QPWDLVL 0 or 1) allows at most 10 characters.");
        byte[] passwordBytes = SharpSeries.Encoding.CcsidConverter.GetBytes(37, (upper + "          ")[..10]);
        return DesPasswordEncryptor.EncryptPasswordDES(userBytes, passwordBytes, clientSeed, serverSeed);
    }

    internal static byte[] Sha1(string user, string password, byte[] clientSeed, byte[] serverSeed)
    {
        byte[] userBytes = System.Text.Encoding.BigEndianUnicode.GetBytes(PadUser(user));
        byte[] token = SHA1.HashData(Concat(userBytes, System.Text.Encoding.BigEndianUnicode.GetBytes(password.TrimEnd())));
        return SHA1.HashData(Concat(token, serverSeed, clientSeed, userBytes, Sequence));
    }

    internal static byte[] Sha512(string user, string password, byte[] clientSeed, byte[] serverSeed)
    {
        byte[] token = Level4Token(user, password);
        byte[] userBytes = System.Text.Encoding.BigEndianUnicode.GetBytes(PadUser(user));
        return SHA512.HashData(Concat(token, serverSeed, clientSeed, userBytes, Sequence));
    }

    /// <summary>
    /// The level 4 password token: PBKDF2 with HMAC-SHA-512 over the UTF-8 password (the
    /// bytes Java derives from the PBEKeySpec JTOpen builds), 10022 iterations, 64 bytes,
    /// salted with the SHA-256 of the UTF-16 padded user ID and the password's last four
    /// characters (blank-padded).
    /// </summary>
    internal static byte[] Level4Token(string user, string password)
    {
        if (password.StartsWith('*'))
            throw new ArgumentException("A password cannot begin with '*'.");
        string tail = password.Length >= 4 ? password[^4..] : (password + "    ")[..4];
        byte[] salt = SHA256.HashData(System.Text.Encoding.BigEndianUnicode.GetBytes(PadUser(user) + tail));
        return Rfc2898DeriveBytes.Pbkdf2(System.Text.Encoding.UTF8.GetBytes(password), salt, 10022, HashAlgorithmName.SHA512, 64);
    }

    private static byte[] Concat(params byte[][] parts)
    {
        var all = new byte[parts.Sum(p => p.Length)];
        int at = 0;
        foreach (var p in parts) { p.CopyTo(all, at); at += p.Length; }
        return all;
    }
}
