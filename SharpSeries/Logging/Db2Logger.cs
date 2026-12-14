using System;

namespace SharpSeries.Logging;

public enum Db2LogLevel
{
    Trace,
    Debug,
    Info,
    Warn,
    Error,
    None
}

public static class Db2Logger
{
    public static Db2LogLevel Level { get; set; } = Db2LogLevel.None;
    public static Action<Db2LogLevel, string>? LogAction { get; set; }

    /// <summary>
    /// When true, Trace logging includes SQL text with its parameter values and hex
    /// dumps of the packets sent and received, which contain row data and queue entries.
    /// Off by default: turn it on only to diagnose a problem, and treat the log as
    /// sensitive while it is on. The sign-on packet carrying the password token is never
    /// dumped, and connection strings are never logged.
    /// </summary>
    public static bool IncludeSensitiveData { get; set; }

    public static void Log(Db2LogLevel level, string message)
    {
        if (level >= Level && LogAction != null)
        {
            LogAction(level, message);
        }
    }

    public static void Trace(string message) => Log(Db2LogLevel.Trace, message);
    public static void Debug(string message) => Log(Db2LogLevel.Debug, message);
    public static void Info(string message) => Log(Db2LogLevel.Info, message);
    public static void Warn(string message) => Log(Db2LogLevel.Warn, message);
    public static void Error(string message) => Log(Db2LogLevel.Error, message);
}