using System.Buffers.Binary;
using SharpSeries.Encoding;

namespace SharpSeries.HostServer;

/// <summary>
/// The libraries a connection adds to its server job's library list, with the indicator
/// JTOpen's JDLibraryList gives each:
/// <list type="bullet">
/// <item>Without <c>*LIBL</c> in the list, the list replaces the user part of the job's
/// library list: the first library is sent as 'C' (clear, then add) and the rest as 'L'
/// (add last).</item>
/// <item>With <c>*LIBL</c>, the libraries before it go first ('F', add first) and the
/// ones after it last ('L'). Since each 'F' library is added in front of the ones
/// before it, they are sent in reverse order so the job ends up with them as written.</item>
/// </list>
/// </summary>
internal sealed class LibraryList
{
    /// <summary>The library names, in the order they are sent.</summary>
    public IReadOnlyList<string> Names { get; }

    /// <summary>One indicator per name: 'C', 'F' or 'L'.</summary>
    public IReadOnlyList<char> Indicators { get; }

    /// <summary>The first library named, which becomes the default schema with SQL naming when none is set.</summary>
    public string? First { get; }

    private LibraryList(List<string> names, List<char> indicators, string? first)
    {
        Names = names;
        Indicators = indicators;
        First = first;
    }

    /// <summary>
    /// Parses a list separated by commas, spaces, colons or semicolons, as JTOpen's
    /// "libraries" property is. Names are upper-cased unless written in double quotes.
    /// <paramref name="defaultSchema"/>, when set and not in the list, is added at its front.
    /// Returns null for an empty list.
    /// </summary>
    public static LibraryList? Parse(string? list, string? defaultSchema = null)
    {
        var tokens = Tokenize(list ?? "");
        if (defaultSchema is { Length: > 0 } schema && !tokens.Any(t => string.Equals(t, schema, StringComparison.Ordinal)))
            tokens.Insert(0, schema);
        if (tokens.Count == 0) return null;

        int libl = tokens.FindIndex(t => t == "*LIBL");
        var names = new List<string>();
        var indicators = new List<char>();
        foreach (var token in tokens)
        {
            if (token == "*LIBL") continue;
            if (token.Length > 10)
                throw new ArgumentException($"Library names are at most 10 characters: '{token}'.");
            names.Add(token);
            indicators.Add(libl >= 0 ? (names.Count <= libl ? 'F' : 'L') : (names.Count == 1 ? 'C' : 'L'));
        }
        if (names.Count == 0) return null;
        string first = names[0];
        if (libl > 1)
            names.Reverse(0, libl); // the 'F' libraries come before *LIBL, one per position
        return new LibraryList(names, indicators, first);
    }

    private static List<string> Tokenize(string list)
    {
        var tokens = new List<string>();
        int i = 0;
        while (i < list.Length)
        {
            char c = list[i];
            if (c is ' ' or ',' or ':' or ';') { i++; continue; }
            int start = i;
            if (c == '"')
            {
                int close = list.IndexOf('"', i + 1);
                i = close < 0 ? list.Length : close + 1;
                tokens.Add(list[start..i]);
            }
            else
            {
                while (i < list.Length && list[i] is not (' ' or ',' or ':' or ';')) i++;
                tokens.Add(list[start..i].ToUpperInvariant());
            }
        }
        return tokens;
    }

    /// <summary>The list of one library: entry <paramref name="index"/> with <paramref name="indicator"/>.</summary>
    internal LibraryList Single(int index, char indicator)
        => new(new List<string> { Names[index] }, new List<char> { indicator }, Names[index]);

    /// <summary>
    /// The list of libraries parameter (0x3813) of an Add Library List request: CCSID (2),
    /// count (2), then per library its indicator (1 byte), name length (2) and name.
    /// </summary>
    internal byte[] ToParameter(int ccsid = 37)
    {
        var parts = Names.Select(n => CcsidConverter.GetBytes(ccsid, n)).ToList();
        byte[] data = new byte[4 + parts.Sum(p => 3 + p.Length)];
        BinaryPrimitives.WriteUInt16BigEndian(data, (ushort)ccsid);
        BinaryPrimitives.WriteUInt16BigEndian(data.AsSpan(2), (ushort)parts.Count);
        int offset = 4;
        for (int i = 0; i < parts.Count; i++)
        {
            CcsidConverter.GetBytes(ccsid, Indicators[i].ToString()).CopyTo(data, offset);
            BinaryPrimitives.WriteUInt16BigEndian(data.AsSpan(offset + 1), (ushort)parts[i].Length);
            parts[i].CopyTo(data, offset + 3);
            offset += 3 + parts[i].Length;
        }
        return data;
    }
}
