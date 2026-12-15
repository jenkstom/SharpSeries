using SharpSeries.Commands;

namespace SharpSeries.SystemApi;

/// <summary>
/// Basic information about a job (format JOBI0100 of the Retrieve Job Information API,
/// QUSRJOBI). <see cref="GetCurrentAsync"/> identifies the server job that runs the
/// connection's commands.
/// </summary>
public sealed class JobInfo
{
    private const int ReceiverLength = 86;

    /// <summary>The job name, e.g. QZRCSRVS.</summary>
    public string Name { get; init; } = "";

    /// <summary>The user profile the job was started under (QUSER for prestart jobs).</summary>
    public string User { get; init; } = "";

    /// <summary>The 6-digit job number.</summary>
    public string Number { get; init; } = "";

    /// <summary>The job's internal identifier, for later calls by internal ID.</summary>
    public byte[] InternalId { get; init; } = Array.Empty<byte>();

    /// <summary>The job status, e.g. *ACTIVE.</summary>
    public string Status { get; init; } = "";

    /// <summary>The job type code: B batch, I interactive, S subsystem monitor, ...</summary>
    public string Type { get; init; } = "";

    /// <summary>The job subtype code (blank, E, P prestart, ...).</summary>
    public string Subtype { get; init; } = "";

    /// <summary>The run priority, 1 (highest) to 99.</summary>
    public int RunPriority { get; init; }

    /// <summary>The time slice in milliseconds.</summary>
    public int TimeSlice { get; init; }

    /// <summary>The default wait time in seconds.</summary>
    public int DefaultWait { get; init; }

    /// <summary>The qualified job name: number/user/name.</summary>
    public string QualifiedName => $"{Number}/{User}/{Name}";

    /// <summary>The qualified job name.</summary>
    public override string ToString() => QualifiedName;

    /// <summary>Retrieves the server job of <paramref name="connection"/> (QUSRJOBI for job "*").</summary>
    public static async Task<JobInfo> GetCurrentAsync(CommandConnection connection, CancellationToken cancellationToken = default)
    {
        int ccsid = await ApiCall.JobCcsidAsync(connection, cancellationToken).ConfigureAwait(false);
        var result = await ApiCall.CallAsync(connection, "QUSRJOBI",
        [
            ProgramParameter.Output(ReceiverLength),
            ProgramParameter.Input(HostData.Int32(ReceiverLength)),
            ProgramParameter.Input(HostData.Text("JOBI0100", 8, ccsid)),
            ProgramParameter.Input(HostData.Text("*", 26, ccsid)),
            ProgramParameter.Input(HostData.Text("", 16, ccsid)),
            ApiCall.ErrorCode(),
        ], cancellationToken).ConfigureAwait(false);
        return Parse(result.GetOutput(0), ccsid);
    }

    /// <summary>Parses a JOBI0100 receiver.</summary>
    internal static JobInfo Parse(byte[] r, int ccsid) => new()
    {
        Name = HostData.ReadText(r, 8, 10, ccsid),
        User = HostData.ReadText(r, 18, 10, ccsid),
        Number = HostData.ReadText(r, 28, 6, ccsid),
        InternalId = r.AsSpan(34, 16).ToArray(),
        Status = HostData.ReadText(r, 50, 10, ccsid),
        Type = HostData.ReadText(r, 60, 1, ccsid),
        Subtype = HostData.ReadText(r, 61, 1, ccsid),
        RunPriority = HostData.ReadInt32(r, 64),
        TimeSlice = HostData.ReadInt32(r, 68),
        DefaultWait = HostData.ReadInt32(r, 72),
    };
}
