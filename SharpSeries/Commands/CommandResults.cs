namespace SharpSeries.Commands;

/// <summary>Which messages the server returns with a command or program call (JTOpen MESSAGE_OPTION_*).</summary>
public enum MessageOption
{
    /// <summary>Up to 10 messages (the server's original behaviour).</summary>
    UpTo10 = 0,

    /// <summary>No messages.</summary>
    None = 1,

    /// <summary>
    /// Every message sent while the command or program ran (the default). Servers below
    /// data stream level 7 fall back to <see cref="UpTo10"/>.
    /// </summary>
    All = 2,
}

/// <summary>The outcome of running a CL command.</summary>
public class CommandResult
{
    internal CommandResult(bool success, int returnCode, IReadOnlyList<HostMessage> messages)
    {
        Success = success;
        ReturnCode = returnCode;
        Messages = messages;
    }

    /// <summary>True when the command or program completed without an escape message.</summary>
    public bool Success { get; }

    /// <summary>The remote command server's return code (0 on success, 0x0400 command failed, 0x0500/0x0501 program call failed).</summary>
    public int ReturnCode { get; }

    /// <summary>The messages returned, oldest first. On failure the last is normally the escape message.</summary>
    public IReadOnlyList<HostMessage> Messages { get; }

    /// <summary>Throws a <see cref="CommandException"/> carrying the messages when <see cref="Success"/> is false.</summary>
    public void ThrowIfFailed(string what = "The request")
    {
        if (!Success) throw CommandException.FromMessages(what, ReturnCode, Messages);
    }
}

/// <summary>The outcome of a program call: success, messages and each parameter's output.</summary>
public class ProgramCallResult : CommandResult
{
    internal ProgramCallResult(bool success, int returnCode, IReadOnlyList<HostMessage> messages, IReadOnlyList<byte[]?> outputData)
        : base(success, returnCode, messages)
    {
        OutputData = outputData;
    }

    /// <summary>
    /// Output data per parameter, in parameter order: the returned bytes (exactly the
    /// parameter's output length) for output and input/output parameters, null for
    /// input-only and null parameters and for every parameter when the call failed.
    /// </summary>
    public IReadOnlyList<byte[]?> OutputData { get; }

    /// <summary>The output of parameter <paramref name="index"/>; throws if it has none.</summary>
    public byte[] GetOutput(int index)
        => OutputData[index] ?? throw new InvalidOperationException(
            Success ? $"Parameter {index} is not an output parameter." : "The program call failed; no output was returned.");
}

/// <summary>What a service program procedure returns (JTOpen ServiceProgramCall return value formats).</summary>
public enum ServiceProgramReturnFormat
{
    /// <summary>The procedure returns nothing (void).</summary>
    None = 0,

    /// <summary>The procedure returns a 4-byte integer; errno comes back with it.</summary>
    Integer = 1,
}

/// <summary>The outcome of a service program procedure call.</summary>
public sealed class ServiceProgramCallResult : ProgramCallResult
{
    internal ServiceProgramCallResult(ProgramCallResult call, IReadOnlyList<byte[]?> procedureOutput, int? returnValue, int? errno)
        : base(call.Success, call.ReturnCode, call.Messages, procedureOutput)
    {
        ReturnValue = returnValue;
        Errno = errno;
    }

    /// <summary>The integer the procedure returned, or null for a void procedure or a failed call.</summary>
    public int? ReturnValue { get; }

    /// <summary>
    /// The errno value after the call (integer procedures only). Meaningful only when
    /// the return value reports an error: procedures need not clear it on success.
    /// </summary>
    public int? Errno { get; }
}
