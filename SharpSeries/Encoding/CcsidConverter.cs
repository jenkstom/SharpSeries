using System.Collections.Concurrent;
using System.Text;

namespace SharpSeries.Encoding;

internal static class CcsidConverter
{
    private static readonly ConcurrentDictionary<int, System.Text.Encoding> _encodings = new();

    static CcsidConverter()
    {
        System.Text.Encoding.RegisterProvider(CodePagesEncodingProvider.Instance);
    }

    // IBM CCSIDs whose .NET code page number differs. The national EBCDIC code pages
    // are 20xxx in .NET; the euro variants (1140-1149) and the rest keep their number.
    private static readonly Dictionary<int, int> CodePageForCcsid = new()
    {
        [273] = 20273,  // Germany, Austria
        [277] = 20277,  // Denmark, Norway
        [278] = 20278,  // Finland, Sweden
        [280] = 20280,  // Italy
        [284] = 20284,  // Spain, Latin America
        [285] = 20285,  // United Kingdom
        [290] = 20290,  // Japanese Katakana (single-byte)
        [297] = 20297,  // France
        [420] = 20420,  // Arabic
        [423] = 20423,  // Greek
        [424] = 20424,  // Hebrew
        [833] = 20833,  // Korean (single-byte)
        [838] = 20838,  // Thai
        [871] = 20871,  // Iceland
        [880] = 20880,  // Cyrillic
        [905] = 20905,  // Turkish
        [1025] = 21025, // Cyrillic
        [367] = 20127,  // US-ASCII
        [819] = 28591,  // ISO 8859-1
        [912] = 28592,  // ISO 8859-2
        [915] = 28595,  // ISO 8859-5
        [1089] = 28596, // ISO 8859-6
        [813] = 28597,  // ISO 8859-7
        [916] = 28598,  // ISO 8859-8
        [920] = 28599,  // ISO 8859-9
        [923] = 28605,  // ISO 8859-15
    };

    // IBM-only ASCII CCSIDs that .NET has a close code page for.
    private static readonly Dictionary<int, int> AsciiCodePageForCcsid = new()
    {
        [943] = 932,   // Japanese PC mixed (Shift-JIS)
        [1386] = 936,  // Simplified Chinese GBK mixed
        [1363] = 949,  // Korean PC mixed
    };

    // Mixed (SBCS + DBCS with SO/SI) EBCDIC CCSIDs: the JTOpen single-byte and
    // double-byte tables each one uses (JTOpen's ConvTable<ccsid>.java), and whether
    // U+203E is single-byte first. 1390 is not in JTOpen: it is 1399's double-byte
    // half (16684 with extensions) with 930's single-byte Katakana half plus euro.
    private static readonly Dictionary<int, (int Single, int Double, bool Overline)> MixedTables = new()
    {
        [930] = (1000930, 2000930, false),  // Japanese Katakana
        [939] = (5123, 2000930, false),     // Japanese Latin
        [5026] = (1000930, 2000930, false), // Japanese Katakana
        [5035] = (5123, 2000930, false),    // Japanese Latin
        [1390] = (1000930, 2001399, false), // Japanese Katakana, extended
        [1399] = (5123, 2001399, false),    // Japanese Latin, extended
        [933] = (833, 834, false),          // Korean
        [1364] = (833, 834, false),         // Korean, extended
        [935] = (836, 2001388, true),       // Simplified Chinese
        [1388] = (1001388, 2001388, true),  // Simplified Chinese GBK
        [937] = (37, 835, false),           // Traditional Chinese
        [1371] = (1001371, 2001371, false), // Traditional Chinese, extended
    };

    // Pure double-byte EBCDIC CCSIDs (GRAPHIC data): the JTOpen table each one uses.
    private static readonly Dictionary<int, int> DoubleTables = new()
    {
        [300] = 300, [4396] = 300,                  // Japanese
        [16684] = 16684, [8492] = 16684,            // Japanese, extended
        [834] = 834, [4930] = 834, [9026] = 834, [13122] = 834, // Korean
        [837] = 837, [4933] = 837, [9029] = 837,    // Simplified Chinese
        [835] = 835, [4931] = 835,                  // Traditional Chinese
    };

    // Single-byte EBCDIC CCSIDs with no .NET code page that JTOpen has tables for
    // (the single-byte halves of the mixed CCSIDs, usable on their own).
    private static readonly Dictionary<int, int> SingleTables = new()
    {
        [1027] = 1027,     // Japanese Latin
        [5123] = 5123,     // Japanese Latin, with euro
        [291] = 1000930,   // Japanese Katakana
        [8482] = 1000930,  // Japanese Katakana, with euro
        [13121] = 833,     // Korean
        [836] = 836,       // Simplified Chinese
        [13124] = 836,     // Simplified Chinese
    };

    /// <summary>
    /// Gets the Encoding for an IBM CCSID: EBCDIC and ASCII single-byte code pages,
    /// UTF-8 (1208), UTF-16 (1200, 13488), and the CJK mixed (SBCS + DBCS with SO/SI,
    /// e.g. 930, 933, 935, 937, 939, 1364, 1371, 1388, 1390, 1399, 5026, 5035) and
    /// double-byte (GRAPHIC, e.g. 300, 834, 835, 837, 4396, 4930, 4933, 16684) EBCDIC
    /// CCSIDs, using JTOpen's conversion tables. Unmappable characters become the code
    /// page's substitution character (0x3F, or 0xFEFE in double-byte data), never a
    /// "similar" character (best-fit can turn harmless text into syntax, e.g. U+FF07
    /// into an apostrophe).
    /// </summary>
    /// <exception cref="NotSupportedException">
    /// The CCSID is 65535 (binary data, not text) or is not supported.
    /// </exception>
    public static System.Text.Encoding GetEncoding(int ccsid)
    {
        return _encodings.GetOrAdd(ccsid, id =>
        {
            switch (id)
            {
                case 65535:
                    throw new NotSupportedException("CCSID 65535 marks binary data (FOR BIT DATA), not text.");
                case 1208:
                    return new UTF8Encoding(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: false);
                case 1200:
                case 13488:
                    return new UnicodeEncoding(bigEndian: true, byteOrderMark: false, throwOnInvalidBytes: false);
            }

            if (MixedTables.TryGetValue(id, out var mixed))
                return new MixedEbcdicEncoding(id, CjkTables.Single(mixed.Single), CjkTables.Double(mixed.Double), mixed.Overline);
            if (DoubleTables.TryGetValue(id, out var dbcs))
                return new DoubleByteEbcdicEncoding(id, CjkTables.Double(dbcs));

            int codePage = CodePageForCcsid.TryGetValue(id, out var mapped) ? mapped
                : AsciiCodePageForCcsid.TryGetValue(id, out var ascii) ? ascii : id;
            try
            {
                return System.Text.Encoding.GetEncoding(codePage, EncoderFallback.ReplacementFallback, DecoderFallback.ReplacementFallback);
            }
            catch (Exception ex) when (ex is NotSupportedException or ArgumentException)
            {
                if (SingleTables.TryGetValue(id, out var sbcs))
                    return new SingleByteEbcdicEncoding(id, CjkTables.Single(sbcs));

                throw new NotSupportedException(
                    $"CCSID {id} is not supported. CAST the column to a supported CCSID (for example VARCHAR(n) CCSID 1208) in the query.", ex);
            }
        });
    }

    /// <summary>
    /// Converts a ROS EBCDIC string from the byte span to standard C# string using the specified CCSID.
    /// </summary>
    public static string GetString(int ccsid, ReadOnlySpan<byte> bytes)
    {
        var encoding = GetEncoding(ccsid);
        return encoding.GetString(bytes);
    }

    /// <summary>
    /// Converts a C# string into EBCDIC bytes for the specified CCSID.
    /// </summary>
    public static int GetBytes(int ccsid, ReadOnlySpan<char> chars, Span<byte> bytes)
    {
        var encoding = GetEncoding(ccsid);
        return encoding.GetBytes(chars, bytes);
    }

    /// <summary>
    /// Gets a byte representation of the string.
    /// </summary>
    public static byte[] GetBytes(int ccsid, string value)
    {
        var encoding = GetEncoding(ccsid);
        return encoding.GetBytes(value);
    }

    /// <summary>
    /// Encodes as much of <paramref name="value"/> as fits in <paramref name="maxByteCount"/>
    /// bytes, cutting only between characters: never inside a double-byte character or a
    /// surrogate pair, and (for mixed CCSIDs) with every shift-out closed by its shift-in
    /// within the limit. <paramref name="charsEncoded"/> is the number of UTF-16 units of
    /// <paramref name="value"/> that were encoded.
    /// </summary>
    public static byte[] GetBytes(int ccsid, string value, int maxByteCount, out int charsEncoded)
    {
        if (maxByteCount < 0) throw new ArgumentOutOfRangeException(nameof(maxByteCount));
        var encoding = GetEncoding(ccsid);
        byte[] all = encoding.GetBytes(value);
        if (all.Length <= maxByteCount)
        {
            charsEncoded = value.Length;
            return all;
        }

        // The longest prefix that fits, among the prefixes that end between characters.
        // Byte counts never shrink as a prefix grows (a mixed prefix ends in an SI that a
        // longer one may move, but not drop), so a binary search finds it.
        var ends = new List<int>(value.Length + 1);
        for (int i = 0; i <= value.Length; i++)
            if (i == 0 || i == value.Length || !(char.IsHighSurrogate(value[i - 1]) && char.IsLowSurrogate(value[i])))
                ends.Add(i);
        int low = 0, high = ends.Count - 1; // ends[low] fits; ends[high + 1] does not
        while (low < high)
        {
            int mid = (low + high + 1) / 2;
            if (encoding.GetByteCount(value.ToCharArray(0, ends[mid])) <= maxByteCount) low = mid;
            else high = mid - 1;
        }
        low = ends[low];
        charsEncoded = low;
        return encoding.GetBytes(value.ToCharArray(0, low));
    }
}
