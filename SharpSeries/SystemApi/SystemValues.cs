// This file is a derivative work of JTOpen (SystemValueUtility.java).
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 1997-2003 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.
// This file has been modified from the original.

using SharpSeries.Commands;

namespace SharpSeries.SystemApi;

/// <summary>The value of one system value, as QWCRSVAL returns it.</summary>
public sealed class SystemValue
{
    internal SystemValue(string name, bool isCharacter, byte[] data, int ccsid)
    {
        Name = name;
        IsCharacter = isCharacter;
        Data = data;
        if (isCharacter)
            Text = HostData.ReadText(data, ccsid);
        else if (data.Length == 4)
            Integer = HostData.ReadInt32(data);
        else if (data.Length == 8)
            Integer = HostData.ReadInt64(data);
    }

    /// <summary>The system value's name, e.g. QDATE.</summary>
    public string Name { get; }

    /// <summary>True for a character value; false for a binary one (e.g. QCCSID).</summary>
    public bool IsCharacter { get; }

    /// <summary>The value's bytes as returned.</summary>
    public byte[] Data { get; }

    /// <summary>A character value, trailing blanks removed; null for a binary value.</summary>
    public string? Text { get; }

    /// <summary>A binary value (4 or 8 bytes); null for a character value.</summary>
    public long? Integer { get; }

    /// <summary>The text or the integer.</summary>
    public override string ToString() => Text ?? Integer?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? Convert.ToHexString(Data);
}

/// <summary>
/// Retrieves system values (QDATE, QTIME, QCCSID, QMODEL, ...) with the Retrieve System
/// Values API, QWCRSVAL.
/// </summary>
public static class SystemValues
{
    private const int ReceiverLength = 16384;

    /// <summary>Retrieves one system value, e.g. <c>await SystemValues.GetAsync(conn, "QDATE")</c>.</summary>
    /// <exception cref="CommandException">The name is not a system value, or the user may not read it.</exception>
    public static async Task<SystemValue> GetAsync(CommandConnection connection, string name, CancellationToken cancellationToken = default)
        => (await GetAsync(connection, [name], cancellationToken).ConfigureAwait(false))[0];

    /// <summary>Retrieves several system values in one call, in the order asked.</summary>
    /// <exception cref="CommandException">A name is not a system value, or the user may not read one.</exception>
    public static async Task<IReadOnlyList<SystemValue>> GetAsync(CommandConnection connection, IReadOnlyList<string> names, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(names);
        if (names.Count == 0) throw new ArgumentException("Name at least one system value.", nameof(names));
        int ccsid = await ApiCall.JobCcsidAsync(connection, cancellationToken).ConfigureAwait(false);

        byte[] nameList = new byte[names.Count * 10];
        for (int i = 0; i < names.Count; i++)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(names[i], nameof(names));
            HostData.Text(names[i].Trim().ToUpperInvariant(), 10, ccsid).CopyTo(nameList, i * 10);
        }

        var result = await ApiCall.CallAsync(connection, "QWCRSVAL",
        [
            ProgramParameter.Output(ReceiverLength),
            ProgramParameter.Input(HostData.Int32(ReceiverLength)),
            ProgramParameter.Input(HostData.Int32(names.Count)),
            ProgramParameter.Input(nameList),
            ApiCall.ErrorCode(),
        ], cancellationToken).ConfigureAwait(false);

        return Parse(result.GetOutput(0), ccsid);
    }

    /// <summary>
    /// Parses a QWCRSVAL receiver: a count, an offset per value, and per value its name
    /// (10), type ('C', 'B', or blank when not available), status (blank, 'L' locked,
    /// 'A' not authorized), data length and data.
    /// </summary>
    internal static List<SystemValue> Parse(byte[] receiver, int ccsid)
    {
        int count = HostData.ReadInt32(receiver, 0);
        var values = new List<SystemValue>(count);
        for (int i = 0; i < count; i++)
        {
            int offset = HostData.ReadInt32(receiver, 4 + i * 4);
            string name = HostData.ReadText(receiver, offset, 10, ccsid);
            char type = HostData.ReadText(receiver, offset + 10, 1, ccsid) is { Length: 1 } t ? t[0] : ' ';
            char status = HostData.ReadText(receiver, offset + 11, 1, ccsid) is { Length: 1 } s ? s[0] : ' ';
            int length = HostData.ReadInt32(receiver, offset + 12);
            if (status == 'A')
                throw new CommandException($"Not authorized to system value {name}.", 0);
            if (status == 'L')
                throw new CommandException($"System value {name} is locked and could not be retrieved.", 0);
            if (type is not ('C' or 'B'))
                throw new CommandException($"System value {name} is not available.", 0);
            if (offset + 16 + length > receiver.Length)
                throw new InvalidDataException($"System value {name} does not fit in the receiver.");
            values.Add(new SystemValue(name, type == 'C', receiver.AsSpan(offset + 16, length).ToArray(), ccsid));
        }
        return values;
    }
}
