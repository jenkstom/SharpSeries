using SharpSeries.Commands;

namespace SharpSeries.SystemApi;

/// <summary>Shared plumbing for the system API wrappers.</summary>
internal static class ApiCall
{
    /// <summary>
    /// The standard API error code parameter with bytes provided = 0: the API reports
    /// errors as escape messages, so a failed call fails the program call (JTOpen ErrorCodeParameter).
    /// </summary>
    public static ProgramParameter ErrorCode() => ProgramParameter.Input(new byte[4]);

    /// <summary>Opens the connection if needed and returns the server job CCSID for text fields.</summary>
    public static async Task<int> JobCcsidAsync(CommandConnection connection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        return connection.JobCcsid;
    }

    /// <summary>Calls an API in QSYS and throws a <see cref="CommandException"/> if it fails.</summary>
    public static async Task<ProgramCallResult> CallAsync(CommandConnection connection, string api, IReadOnlyList<ProgramParameter> parameters, CancellationToken cancellationToken)
    {
        var result = await connection.CallProgramAsync("QSYS", api, parameters, cancellationToken).ConfigureAwait(false);
        result.ThrowIfFailed($"The {api} API");
        return result;
    }
}
