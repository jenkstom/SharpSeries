// This file is a derivative work of JTOpen (DBBaseReplyDS.java, DBReplySQLCA.java).
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 1997-2010 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.
// This file has been modified from the original.

using System.Buffers.Binary;
using SharpSeries.Data;
using SharpSeries.Encoding;

namespace SharpSeries.HostServer;

/// <summary>
/// A database server reply: its error class and return code (template bytes 34-39) and
/// its LL/CP parameters, with the diagnostics JTOpen reads from them: message ID
/// (0x3801), first- and second-level message text (0x3802, 0x3803) and the SQLCA (0x3807).
/// </summary>
internal sealed class DbReply
{
    private readonly Dictionary<ushort, (int Offset, int Length)> _parameters = new();

    public byte[] Bytes { get; }
    public int ErrorClass { get; }
    public int ReturnCode { get; }

    public DbReply(byte[] reply)
    {
        if (reply.Length < 40)
            throw new InvalidDataException($"Host Server reply is too short ({reply.Length} bytes) to carry a return code.");
        Bytes = reply;
        ErrorClass = BinaryPrimitives.ReadUInt16BigEndian(reply.AsSpan(34, 2));
        ReturnCode = BinaryPrimitives.ReadInt32BigEndian(reply.AsSpan(36, 4));

        for (int offset = 40; offset + 6 <= reply.Length;)
        {
            int ll = BinaryPrimitives.ReadInt32BigEndian(reply.AsSpan(offset, 4));
            if (ll < 6 || ll > reply.Length - offset) break;
            ushort cp = BinaryPrimitives.ReadUInt16BigEndian(reply.AsSpan(offset + 4, 2));
            _parameters.TryAdd(cp, (offset + 6, ll - 6)); // the first occurrence wins
            offset += ll;
        }
    }

    /// <summary>True when the request failed: a non-zero error class with a negative return code.</summary>
    public bool IsError => ErrorClass != 0 && ReturnCode < 0;

    /// <summary>The data of parameter <paramref name="codePoint"/> (after LL and CP), or empty.</summary>
    public ReadOnlySpan<byte> Parameter(ushort codePoint)
        => _parameters.TryGetValue(codePoint, out var p) ? Bytes.AsSpan(p.Offset, p.Length) : ReadOnlySpan<byte>.Empty;

    public bool Has(ushort codePoint) => _parameters.ContainsKey(codePoint);

    /// <summary>The message ID, such as "SQL0204": CCSID (2) then the text.</summary>
    public string? MessageId => Text(Parameter(0x3801), lengthPrefixed: false);

    /// <summary>The first-level message text: CCSID (2), length (2), text.</summary>
    public string? FirstLevelText => Text(Parameter(0x3802), lengthPrefixed: true);

    /// <summary>The second-level (help) message text: CCSID (2), length (2), text.</summary>
    public string? SecondLevelText => Text(Parameter(0x3803), lengthPrefixed: true);

    private static string? Text(ReadOnlySpan<byte> data, bool lengthPrefixed)
    {
        int start = lengthPrefixed ? 4 : 2;
        if (data.Length <= start) return null;
        int ccsid = BinaryPrimitives.ReadUInt16BigEndian(data);
        var bytes = data.Slice(start);
        string text;
        try { text = CcsidConverter.GetString(ccsid is 0 or 65535 ? 37 : ccsid, bytes); }
        catch (NotSupportedException) { text = CcsidConverter.GetString(37, bytes); }
        text = text.Trim().TrimEnd('\0');
        return text.Length > 0 ? text : null;
    }

    /// <summary>
    /// The SQLCA, if the reply carries one. Layout: SQLCODE at 12, SQLERRML at 16,
    /// SQLERRMC (message tokens) at 18, SQLERRD at 96 (row count in SQLERRD(3) at 104),
    /// SQLSTATE at 131.
    /// </summary>
    public SqlCa? SqlCa
    {
        get
        {
            var data = Parameter(0x3807);
            if (data.Length < 136) return null;
            int errml = Math.Clamp((int)BinaryPrimitives.ReadInt16BigEndian(data.Slice(16, 2)), 0, 70);
            return new SqlCa(
                SqlCode: BinaryPrimitives.ReadInt32BigEndian(data.Slice(12, 4)),
                SqlState: CcsidConverter.GetString(37, data.Slice(131, 5)),
                Tokens: errml > 0 ? CcsidConverter.GetString(37, data.Slice(18, errml)) : "",
                RowCount: BinaryPrimitives.ReadInt32BigEndian(data.Slice(104, 4)),
                ReturnStatus: BinaryPrimitives.ReadInt32BigEndian(data.Slice(96, 4)),
                ResultSetCount: BinaryPrimitives.ReadInt32BigEndian(data.Slice(100, 4)));
        }
    }

    /// <summary>Throws a <see cref="Db2Exception"/> describing the failure if the reply reports one.</summary>
    public DbReply ThrowIfError(string operation)
    {
        if (IsError) throw ToException(operation);
        return this;
    }

    public Db2Exception ToException(string operation) => Db2Exception.FromReply(this, operation);
}

/// <summary>The parts of an SQL communication area the provider reports.</summary>
/// <param name="SqlCode">SQLCODE: negative for an error, positive for a warning.</param>
/// <param name="SqlState">The five-character SQLSTATE.</param>
/// <param name="Tokens">The message replacement tokens (SQLERRMC).</param>
/// <param name="RowCount">SQLERRD(3): the rows the statement inserted, updated, deleted or fetched.</param>
/// <param name="ReturnStatus">SQLERRD(1): after a CALL, the procedure's RETURN value.</param>
/// <param name="ResultSetCount">SQLERRD(2): after a CALL, how many result sets the procedure returned.</param>
internal sealed record SqlCa(int SqlCode, string SqlState, string Tokens, int RowCount, int ReturnStatus, int ResultSetCount = 0);

/// <summary>What running a statement produced: rows affected, output parameters, return status.</summary>
/// <param name="RowsAffected">Rows inserted, updated or deleted; -1 if not reported.</param>
/// <param name="Outputs">One row holding every parameter's value after the call, in the
/// format sent for it; null when there were no parameters.</param>
/// <param name="ReturnStatus">A procedure's RETURN value (SQLERRD(1)).</param>
/// <param name="ResultSets">For a CALL, the result sets the procedure returned (SQLERRD(2)).</param>
internal sealed record StatementOutcome(int RowsAffected, QueryResult? Outputs, int ReturnStatus, int ResultSets = 0);
