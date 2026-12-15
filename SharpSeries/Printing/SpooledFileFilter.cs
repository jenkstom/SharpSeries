namespace SharpSeries.Printing;

/// <summary>
/// Selects the spooled files returned by <see cref="SpooledFileConnection.ListAsync"/>.
/// Unset properties do not filter. With no filter at all the server lists the signed-on
/// user's spooled files (user "*CURRENT").
/// </summary>
public sealed class SpooledFileFilter
{
    /// <summary>Owning user profile, "*CURRENT" (the default) or "*ALL".</summary>
    public string? User { get; set; }

    /// <summary>Output queue name, e.g. "QPRINT". Use with <see cref="OutputQueueLibrary"/>.</summary>
    public string? OutputQueue { get; set; }

    /// <summary>Output queue library; "*LIBL" when <see cref="OutputQueue"/> is set without one.</summary>
    public string? OutputQueueLibrary { get; set; }

    /// <summary>Form type, e.g. "*STD", or "*ALL".</summary>
    public string? FormType { get; set; }

    /// <summary>User data (USRDTA), or "*ALL".</summary>
    public string? UserData { get; set; }
}
