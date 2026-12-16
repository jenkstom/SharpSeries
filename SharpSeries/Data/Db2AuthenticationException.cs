using System.Data.Common;

namespace SharpSeries.Data;

/// <summary>Why the IBM i host server refused a sign-on.</summary>
public enum Db2AuthenticationFailure
{
    /// <summary>A reason not listed here; see <see cref="Db2AuthenticationException.ReturnCode"/>.</summary>
    Other,
    /// <summary>The user profile does not exist.</summary>
    UserIdUnknown,
    /// <summary>The user profile is disabled (STATUS(*DISABLED)).</summary>
    UserIdDisabled,
    /// <summary>The password is not correct.</summary>
    PasswordIncorrect,
    /// <summary>The password is not correct, and the next wrong one disables the user profile.</summary>
    PasswordIncorrectNextAttemptDisables,
    /// <summary>The password has expired: change it (CHGPWD) before signing on.</summary>
    PasswordExpired,
    /// <summary>The user profile has PASSWORD(*NONE) and cannot sign on with a password.</summary>
    NoPassword,
    /// <summary>
    /// The password cannot be used at the server's password level: empty, beginning with
    /// '*', or longer than 10 characters at QPWDLVL 0 or 1. Detected before sending it.
    /// </summary>
    PasswordNotValid,
    /// <summary>The user ID is empty or longer than 10 characters.</summary>
    UserIdNotValid,
    /// <summary>
    /// Multi-factor authentication is required: give the current code in
    /// <see cref="Db2ConnectionStringBuilder.AdditionalAuthenticationFactor"/>, or it was wrong.
    /// </summary>
    AdditionalFactorRequired,
    /// <summary>An exit program registered for sign-on refused the request.</summary>
    ExitProgramDenied,
    /// <summary>An exit program registered for sign-on could not be found or failed.</summary>
    ExitProgramError,
}

/// <summary>
/// The IBM i host server refused to sign on: a wrong or expired password, an unknown or
/// disabled user profile, a missing multi-factor code. <see cref="Reason"/> says which;
/// <see cref="ReturnCode"/> is the server's code (as JTOpen's AS400SecurityException reports).
/// </summary>
public sealed class Db2AuthenticationException : DbException
{
    /// <summary>Creates an exception. The provider raises these itself; construct one only to test code that handles them.</summary>
    /// <param name="reason">Why sign-on was refused.</param>
    /// <param name="message">The message to report.</param>
    /// <param name="returnCode">The sign-on server's return code.</param>
    public Db2AuthenticationException(Db2AuthenticationFailure reason, string message, int returnCode = 0)
        : base(message)
    {
        Reason = reason;
        ReturnCode = returnCode;
        HResult = returnCode != 0 ? returnCode : unchecked((int)0x80131904);
    }

    /// <summary>Why the sign-on failed.</summary>
    public Db2AuthenticationFailure Reason { get; }

    /// <summary>The start-server reply's return code, such as 0x0003000B; 0 when the client refused first.</summary>
    public int ReturnCode { get; }

    /// <summary>"28000": invalid authorization specification.</summary>
#if NET
    public override string? SqlState => "28000";
#else
    public string? SqlState => "28000";
#endif

    /// <summary>Maps a start-server or seed-exchange return code, as JTOpen's AS400ImplRemote.returnSecurityException does.</summary>
    internal static Db2AuthenticationException FromReturnCode(int returnCode, string user)
    {
        var (reason, text) = returnCode switch
        {
            0x00010007 => (Db2AuthenticationFailure.UserIdNotValid, "The user ID length is not valid"),
            0x00010008 => (Db2AuthenticationFailure.PasswordNotValid, "The password length is not valid"),
            0x00020001 => (Db2AuthenticationFailure.UserIdUnknown, $"User profile {user} does not exist"),
            0x00020002 => (Db2AuthenticationFailure.UserIdDisabled, $"User profile {user} is disabled"),
            0x00020003 => (Db2AuthenticationFailure.Other, "The user ID does not match the authentication token"),
            0x0003000B => (Db2AuthenticationFailure.PasswordIncorrect, $"The password for {user} is not correct"),
            0x0003000C => (Db2AuthenticationFailure.PasswordIncorrectNextAttemptDisables, $"The password for {user} is not correct; the next incorrect one disables the user profile"),
            0x0003000D => (Db2AuthenticationFailure.PasswordExpired, $"The password for {user} has expired"),
            0x00030010 => (Db2AuthenticationFailure.NoPassword, $"User profile {user} has no password (*NONE)"),
            0x00030013 => (Db2AuthenticationFailure.PasswordNotValid, "The password is not valid"),
            0x00050001 or 0x00050002 or 0x00050003 => (Db2AuthenticationFailure.ExitProgramError, "A sign-on exit program failed"),
            0x00050004 => (Db2AuthenticationFailure.ExitProgramDenied, "A sign-on exit program refused the request"),
            _ => (Db2AuthenticationFailure.Other, "The server refused the sign-on"),
        };
        return new Db2AuthenticationException(reason, $"{text} (return code 0x{returnCode:X8}).", returnCode);
    }
}
