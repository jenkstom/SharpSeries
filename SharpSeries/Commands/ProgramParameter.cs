// This file is a derivative work of JTOpen (ProgramParameter.java).
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 1997-2003 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.
// This file has been modified from the original.

namespace SharpSeries.Commands;

/// <summary>How a parameter is passed to a service program procedure.</summary>
public enum ParameterPassing
{
    /// <summary>The procedure receives the value itself (a 4-byte integer at most).</summary>
    ByValue = 1,

    /// <summary>The procedure receives a pointer to the data (the default; programs always get this).</summary>
    ByReference = 2,
}

/// <summary>The direction of a program parameter, derived from its input and output.</summary>
public enum ParameterUsage
{
    /// <summary>Data is sent to the program; nothing comes back.</summary>
    Input = 1,

    /// <summary>The program fills a buffer of <see cref="ProgramParameter.OutputLength"/> bytes.</summary>
    Output = 2,

    /// <summary>Data is sent and the program's changes to it come back.</summary>
    InputOutput = 3,

    /// <summary>A null pointer is passed.</summary>
    Null = 0xFF,
}

/// <summary>
/// One parameter of a program or service program call. Every parameter is passed by
/// reference to a buffer of <see cref="MaxLength"/> bytes: the input data, zero-padded to
/// the output length when that is larger. The program's changes to the buffer come back
/// when <see cref="OutputLength"/> is above zero.
/// </summary>
/// <remarks>
/// Build parameter data with <see cref="HostData"/> (text, binary integers, packed and
/// zoned decimals). A parameter object is not changed by a call, so it can be reused.
/// </remarks>
public sealed class ProgramParameter
{
    private ProgramParameter(byte[]? input, int outputLength, bool isNull, ParameterPassing passing)
    {
        if (outputLength < 0) throw new ArgumentOutOfRangeException(nameof(outputLength), "The output length cannot be negative.");
        InputData = input;
        OutputLength = outputLength;
        IsNull = isNull;
        Passing = passing;
    }

    /// <summary>An input parameter: <paramref name="data"/> is sent and nothing comes back.</summary>
    public static ProgramParameter Input(byte[] data, ParameterPassing passing = ParameterPassing.ByReference)
        => new(data ?? throw new ArgumentNullException(nameof(data)), 0, false, passing);

    /// <summary>An output parameter: the program fills a buffer of <paramref name="length"/> bytes.</summary>
    public static ProgramParameter Output(int length)
        => length > 0 ? new(null, length, false, ParameterPassing.ByReference)
                      : throw new ArgumentOutOfRangeException(nameof(length), "An output parameter needs a length above zero.");

    /// <summary>
    /// An input/output parameter: <paramref name="data"/> is sent in a buffer of
    /// <paramref name="outputLength"/> bytes (at least the data's length), and the
    /// buffer's contents after the call come back.
    /// </summary>
    public static ProgramParameter InputOutput(byte[] data, int? outputLength = null)
    {
        ArgumentNullException.ThrowIfNull(data);
        int length = outputLength ?? data.Length;
        if (length <= 0) throw new ArgumentOutOfRangeException(nameof(outputLength), "An input/output parameter needs an output length above zero.");
        return new(data, length, false, ParameterPassing.ByReference);
    }

    /// <summary>A null pointer parameter (for an optional parameter the program allows to be null).</summary>
    public static ProgramParameter Null(ParameterPassing passing = ParameterPassing.ByReference) => new(null, 0, true, passing);

    /// <summary>The data sent to the program, or null for an output-only or null parameter.</summary>
    public byte[]? InputData { get; }

    /// <summary>Bytes the program returns in this parameter; 0 for an input-only parameter.</summary>
    public int OutputLength { get; }

    /// <summary>True for a null pointer parameter.</summary>
    public bool IsNull { get; }

    /// <summary>
    /// How a service program procedure receives the parameter. Only used by
    /// <see cref="CommandConnection.CallServiceProgramAsync"/>; programs always receive pointers.
    /// </summary>
    public ParameterPassing Passing { get; }

    /// <summary>The parameter's direction (JTOpen ProgramParameter.getUsage()).</summary>
    public ParameterUsage Usage => IsNull ? ParameterUsage.Null
        : OutputLength == 0 ? ParameterUsage.Input
        : InputData == null ? ParameterUsage.Output
        : ParameterUsage.InputOutput;

    /// <summary>Size of the buffer the program receives: the larger of the input and output lengths.</summary>
    public int MaxLength => InputData == null ? OutputLength : Math.Max(InputData.Length, OutputLength);
}
