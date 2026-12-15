using System.Globalization;

namespace SharpSeries.Printing;

/// <summary>
/// A spooled file: the five values that identify it (name, number and the job that
/// created it) and, when it came from <see cref="SpooledFileConnection.ListAsync"/>,
/// its main attributes.
/// </summary>
public sealed class SpooledFileInfo
{
    /// <summary>
    /// Identifies a spooled file by name, number and job, for example to delete one
    /// whose identity is already known.
    /// </summary>
    public SpooledFileInfo(string name, int number, string jobName, string jobUser, string jobNumber)
    {
        Name = name;
        Number = number;
        JobName = jobName;
        JobUser = jobUser;
        JobNumber = jobNumber;
    }

    /// <summary>Spooled file name, e.g. "QPRTLIBL".</summary>
    public string Name { get; }

    /// <summary>Spooled file number within its job.</summary>
    public int Number { get; }

    /// <summary>Name of the job that created the file.</summary>
    public string JobName { get; }

    /// <summary>User of the job that created the file.</summary>
    public string JobUser { get; }

    /// <summary>Number of the job that created the file (6 digits).</summary>
    public string JobNumber { get; }

    /// <summary>System the job ran on, when the server reports it.</summary>
    public string? JobSystem { get; init; }

    /// <summary>Status, e.g. "*READY", "*HELD", "*SAVED", "*OPEN".</summary>
    public string? Status { get; init; }

    /// <summary>Total pages.</summary>
    public int? Pages { get; init; }

    /// <summary>When the spooled file was created (server local time).</summary>
    public DateTime? CreatedAt { get; init; }

    /// <summary>Output queue holding the file.</summary>
    public string? OutputQueue { get; init; }

    /// <summary>Library of the output queue.</summary>
    public string? OutputQueueLibrary { get; init; }

    /// <summary>Form type, e.g. "*STD".</summary>
    public string? FormType { get; init; }

    /// <summary>User data (USRDTA).</summary>
    public string? UserData { get; init; }

    // Creation date (CYYMMDD) and time (HHMMSS) as the server sent them: part of the
    // spooled file's identity on current releases.
    internal string? RawDate { get; init; }
    internal string? RawTime { get; init; }

    /// <inheritdoc/>
    public override string ToString() => $"{Name} #{Number} ({JobNumber}/{JobUser}/{JobName})";

    /// <summary>Turns CYYMMDD and HHMMSS into a date and time; null when either is not valid.</summary>
    internal static DateTime? ParseDateTime(string? cyymmdd, string? hhmmss)
    {
        if (cyymmdd is not { Length: 7 } || !int.TryParse(cyymmdd, NumberStyles.None, CultureInfo.InvariantCulture, out int d))
            return null;
        int year = 1900 + (d / 1000000) * 100 + (d / 10000) % 100;
        int month = (d / 100) % 100, day = d % 100;
        int h = 0, m = 0, s = 0;
        if (hhmmss is { Length: 6 } && int.TryParse(hhmmss, NumberStyles.None, CultureInfo.InvariantCulture, out int t))
        {
            h = t / 10000; m = (t / 100) % 100; s = t % 100;
        }
        try { return new DateTime(year, month, day, h, m, s, DateTimeKind.Unspecified); }
        catch (ArgumentOutOfRangeException) { return null; }
    }
}
