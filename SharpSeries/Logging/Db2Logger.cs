using System;

namespace SharpSeries.Logging;

/// <summary>How much SharpSeries logs, from most (<see cref="Trace"/>) to nothing (<see cref="None"/>).</summary>
public enum Db2LogLevel
{
    /// <summary>Protocol detail: requests and replies, and with <see cref="Db2Logger.IncludeSensitiveData"/> SQL text, parameter values and packet dumps.</summary>
    Trace,
    /// <summary>Connection, statement and cursor lifecycle.</summary>
    Debug,
    /// <summary>Notable events such as connecting and signing on.</summary>
    Info,
    /// <summary>Recoverable problems and server warnings.</summary>
    Warn,
    /// <summary>Failures, logged just before the exception that reports them is thrown.</summary>
    Error,
    /// <summary>Logs nothing. The default.</summary>
    None
}

/// <summary>
/// The library-wide log. Nothing is logged until you set <see cref="Level"/> and give
/// <see cref="LogAction"/> somewhere to write, for example
/// <c>Db2Logger.Level = Db2LogLevel.Info; Db2Logger.LogAction = (level, msg) =&gt; Console.WriteLine($"[{level}] {msg}");</c>
/// </summary>
/// <remarks>The settings are static and apply to every connection in the process. <see cref="LogAction"/> may be called from several threads at once.</remarks>
public static class Db2Logger
{
    /// <summary>The lowest level written; messages below it are dropped. Defaults to <see cref="Db2LogLevel.None"/>.</summary>
    public static Db2LogLevel Level { get; set; } = Db2LogLevel.None;
    /// <summary>Receives each message at or above <see cref="Level"/>. Null (the default) logs nothing.</summary>
    public static Action<Db2LogLevel, string>? LogAction { get; set; }

    /// <summary>
    /// When true, Trace logging includes SQL text with its parameter values and hex
    /// dumps of the packets sent and received, which contain row data and queue entries.
    /// Off by default: turn it on only to diagnose a problem, and treat the log as
    /// sensitive while it is on. The sign-on packet carrying the password token is never
    /// dumped, and connection strings are never logged.
    /// </summary>
    public static bool IncludeSensitiveData { get; set; }

    /// <summary>Writes <paramref name="message"/> to <see cref="LogAction"/> if <paramref name="level"/> is at or above <see cref="Level"/>.</summary>
    /// <param name="level">The message's level.</param>
    /// <param name="message">The text to log.</param>
    public static void Log(Db2LogLevel level, string message)
    {
        if (level >= Level && LogAction != null)
        {
            LogAction(level, message);
        }
    }

    /// <summary>Logs <paramref name="message"/> at <see cref="Db2LogLevel.Trace"/>.</summary>
    /// <param name="message">The text to log.</param>
    public static void Trace(string message) => Log(Db2LogLevel.Trace, message);
    /// <summary>Logs <paramref name="message"/> at <see cref="Db2LogLevel.Debug"/>.</summary>
    /// <param name="message">The text to log.</param>
    public static void Debug(string message) => Log(Db2LogLevel.Debug, message);
    /// <summary>Logs <paramref name="message"/> at <see cref="Db2LogLevel.Info"/>.</summary>
    /// <param name="message">The text to log.</param>
    public static void Info(string message) => Log(Db2LogLevel.Info, message);
    /// <summary>Logs <paramref name="message"/> at <see cref="Db2LogLevel.Warn"/>.</summary>
    /// <param name="message">The text to log.</param>
    public static void Warn(string message) => Log(Db2LogLevel.Warn, message);
    /// <summary>Logs <paramref name="message"/> at <see cref="Db2LogLevel.Error"/>.</summary>
    /// <param name="message">The text to log.</param>
    public static void Error(string message) => Log(Db2LogLevel.Error, message);
}