// Return codes from JTOpen IFSReturnCodeRep.java and ExtendedIOException.java.
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 1997-2010 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.

namespace SharpSeries.Ifs;

/// <summary>
/// The kind of failure the IBM i file server reported. The numeric values are the
/// server's return codes.
/// </summary>
public enum IfsError
{
    /// <summary>A return code this library does not name; see <see cref="IfsException.ReturnCode"/>.</summary>
    Unknown = -1,
    /// <summary>The file is in use (opened by another job with a conflicting share mode).</summary>
    FileInUse = 1,
    /// <summary>The file or directory does not exist.</summary>
    FileNotFound = 2,
    /// <summary>A directory in the path does not exist.</summary>
    PathNotFound = 3,
    /// <summary>An object with that name already exists.</summary>
    AlreadyExists = 4,
    /// <summary>The user is not authorized to the object or a directory in the path.</summary>
    AccessDenied = 5,
    /// <summary>The file handle is not valid.</summary>
    InvalidHandle = 6,
    /// <summary>The name is not valid in this file system.</summary>
    InvalidName = 7,
    /// <summary>The attribute name is not valid.</summary>
    InvalidAttributeName = 8,
    /// <summary>The directory is not empty.</summary>
    DirectoryNotEmpty = 9,
    /// <summary>A substream of the file is in use.</summary>
    FileSubstreamInUse = 10,
    /// <summary>A resource limit was exceeded (for example the file size limit or disk space).</summary>
    ResourceLimitExceeded = 11,
    /// <summary>A resource is not available.</summary>
    ResourceNotAvailable = 12,
    /// <summary>The user is not authorized to perform the request.</summary>
    RequestDenied = 13,
    /// <summary>The directory entry is damaged.</summary>
    DirectoryEntryDamaged = 14,
    /// <summary>The connection is not valid.</summary>
    InvalidConnection = 15,
    /// <summary>The request is not valid.</summary>
    InvalidRequest = 16,
    /// <summary>The server found a syntax error in the request.</summary>
    DataStreamSyntaxError = 17,
    /// <summary>A parameter is not supported.</summary>
    ParameterNotSupported = 19,
    /// <summary>A parameter value is not supported.</summary>
    ParameterValueNotSupported = 20,
    /// <summary>A value could not be converted.</summary>
    CannotConvertValue = 21,
    /// <summary>The request is not supported by this server.</summary>
    RequestNotSupported = 23,
    /// <summary>The user is not valid.</summary>
    InvalidUser = 24,
    /// <summary>The server reported an unknown error.</summary>
    UnknownServerError = 25,
    /// <summary>A sharing violation: another open of the file denies this access.</summary>
    SharingViolation = 32,
    /// <summary>A byte range of the file is locked.</summary>
    LockViolation = 33,
    /// <summary>The file handle is stale.</summary>
    StaleHandle = 34,
    /// <summary>An exit program rejected the request (not authorized to the command).</summary>
    ExitProgramDenied = 4636,
}

/// <summary>
/// The IBM i file server rejected an integrated file system request.
/// </summary>
/// <remarks>
/// Derives from <see cref="IOException"/> so code that handles stream errors also sees
/// these. Use <see cref="Error"/> to tell common cases apart, for example
/// <c>catch (IfsException ex) when (ex.Error == IfsError.FileNotFound)</c>.
/// </remarks>
public class IfsException : IOException
{
    /// <summary>Creates an exception for a server return code.</summary>
    public IfsException(string message, int returnCode, string? path)
        : base(message)
    {
        ReturnCode = returnCode;
        Path = path;
    }

    /// <summary>The return code the file server sent.</summary>
    public int ReturnCode { get; }

    /// <summary>The path the request was about, when known.</summary>
    public string? Path { get; }

    /// <summary>The kind of failure, from <see cref="ReturnCode"/>.</summary>
    public IfsError Error => Enum.IsDefined(typeof(IfsError), ReturnCode) ? (IfsError)ReturnCode : IfsError.Unknown;

    /// <summary>True when the file or directory (or a directory in its path) does not exist.</summary>
    public bool IsNotFound => Error is IfsError.FileNotFound or IfsError.PathNotFound;

    /// <summary>True when the user is not authorized.</summary>
    public bool IsAccessDenied => Error is IfsError.AccessDenied or IfsError.RequestDenied or IfsError.ExitProgramDenied;

    /// <summary>True when another open of the file is in the way.</summary>
    public bool IsInUse => Error is IfsError.FileInUse or IfsError.FileSubstreamInUse or IfsError.SharingViolation or IfsError.LockViolation;

    internal static IfsException Create(int returnCode, string? path, string operation)
    {
        string what = returnCode switch
        {
            1 => "the file is in use",
            2 => "the file or directory was not found",
            3 => "the path was not found",
            4 => "an object with that name already exists",
            5 => "access to the object is denied",
            6 => "the file handle is not valid",
            7 => "the name is not valid",
            8 => "the attribute name is not valid",
            9 => "the directory is not empty",
            10 => "a substream of the file is in use",
            11 => "a resource limit was exceeded",
            12 => "a resource is not available",
            13 => "the request is not authorized",
            14 => "the directory entry is damaged",
            15 => "the connection is not valid",
            16 => "the request is not valid",
            17 => "the request has a syntax error",
            19 => "a parameter is not supported",
            20 => "a parameter value is not supported",
            21 => "a value could not be converted",
            22 => "end of file",
            23 => "the request is not supported",
            24 => "the user is not valid",
            25 => "the server reported an unknown error",
            32 => "sharing violation",
            33 => "lock violation",
            34 => "the file handle is stale",
            4636 => "an exit program denied the request",
            4692 => "a command check occurred",
            4702 => "the file was closed with damage",
            >= 3391 and <= 3396 => "the object is temporarily unavailable",
            _ => "unknown error",
        };
        string message = path == null
            ? $"IFS {operation} failed: {what} (return code {returnCode})."
            : $"IFS {operation} of '{path}' failed: {what} (return code {returnCode}).";
        return new IfsException(message, returnCode, path);
    }
}
