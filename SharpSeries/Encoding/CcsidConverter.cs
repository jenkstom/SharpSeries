using System.Collections.Concurrent;
using System.Text;

namespace SharpSeries.Encoding;

public static class CcsidConverter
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

    /// <summary>
    /// Gets the Encoding for an IBM CCSID: EBCDIC and ASCII single-byte code pages,
    /// UTF-8 (1208) and UTF-16 (1200, 13488). Unmappable characters become the code
    /// page's substitution character, never a "similar" character (best-fit can turn
    /// harmless text into syntax, e.g. U+FF07 into an apostrophe).
    /// </summary>
    /// <exception cref="NotSupportedException">
    /// The CCSID is 65535 (binary data, not text) or has no .NET equivalent, such as the
    /// mixed and double-byte CJK CCSIDs (930, 935, 937, 939, 1390, 1399, ...).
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

            int codePage = CodePageForCcsid.TryGetValue(id, out var mapped) ? mapped : id;
            try
            {
                return System.Text.Encoding.GetEncoding(codePage, EncoderFallback.ReplacementFallback, DecoderFallback.ReplacementFallback);
            }
            catch (Exception ex) when (ex is NotSupportedException or ArgumentException)
            {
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
}
