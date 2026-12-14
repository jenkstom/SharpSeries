using System.Text;
using System.Text.RegularExpressions;

namespace SharpSeries.HostServer;

/// <summary>
/// Reads statement text for what it does to the session beyond its own result: changes
/// that would follow a pooled session to its next user, and whether it belongs in an SQL
/// package. Literals, delimited identifiers and comments are ignored.
/// </summary>
internal static class SessionState
{
    /// <summary>
    /// True if the statement may leave the session changed for its next user:
    /// <list type="bullet">
    /// <item>SET of a special register or global variable (SET SCHEMA, SET PATH,
    /// SET CURRENT DEGREE, SET SESSION AUTHORIZATION, SET var = ...), but not
    /// SET TRANSACTION, which lasts only for the unit of work;</item>
    /// <item>a CL command through QCMDEXC (library list, job attributes, overrides);</item>
    /// <item>DECLARE GLOBAL TEMPORARY TABLE, and DDL that names QTEMP;</item>
    /// <item>CONNECT, SET CONNECTION, RELEASE and DISCONNECT.</item>
    /// </list>
    /// Procedures and functions that change these internally cannot be seen.
    /// </summary>
    public static bool Changes(string sql)
    {
        string text = SqlText.Mask(sql);
        string start = text.TrimStart('(', ' ', '\t', '\r', '\n');

        if (Regex.IsMatch(start, @"^SET\b") && !Regex.IsMatch(start, @"^SET\s+TRANSACTION\b"))
            return true;
        if (Regex.IsMatch(start, @"^(CONNECT|RELEASE|DISCONNECT)\b"))
            return true;
        if (Regex.IsMatch(start, @"^DECLARE\s+GLOBAL\s+TEMPORARY\b"))
            return true;
        if (Regex.IsMatch(text, @"\bQCMDEXC\b"))
            return true;
        if (Regex.IsMatch(start, @"^(CREATE|ALTER|DROP|RENAME|COMMENT|LABEL|GRANT|REVOKE)\b") && Regex.IsMatch(text, @"\bQTEMP\b"))
            return true;
        return false;
    }

    /// <summary>
    /// Whether extended dynamic support keeps a statement in the SQL package, by JTOpen's
    /// default criteria: statements with parameter markers and INSERT ... SELECT; with
    /// "select" criteria, every SELECT as well.
    /// </summary>
    public static bool BelongsInPackage(string sql, bool hasParameterMarkers, bool criteriaSelect)
    {
        string text = SqlText.Mask(sql).TrimStart('(', ' ', '\t', '\r', '\n');
        if (Regex.IsMatch(text, @"^(DECLARE|CREATE|ALTER|DROP|SET|CONNECT|COMMIT|ROLLBACK)\b") || Regex.IsMatch(text, @"\bCURRENT\s+OF\b"))
            return false;
        if (hasParameterMarkers)
            return true;
        if (Regex.IsMatch(text, @"^INSERT\b") && Regex.IsMatch(text, @"\bSELECT\b"))
            return true;
        return criteriaSelect && Regex.IsMatch(text, @"^(SELECT|WITH|VALUES)\b");
    }
}

/// <summary>Statement text helpers shared by the provider's statement checks.</summary>
internal static class SqlText
{
    /// <summary>
    /// The statement upper-cased with string literals replaced by <c>''</c>, delimited
    /// identifiers by <c>X</c> and comments by a blank, so keywords can be matched
    /// without being fooled by text inside them.
    /// </summary>
    public static string Mask(string sql)
    {
        var masked = new StringBuilder(sql.Length);
        for (int i = 0; i < sql.Length;)
        {
            char c = sql[i];
            if (c == '\'' || c == '"')
            {
                int close = i + 1;
                while (close < sql.Length && !(sql[close] == c && !(close + 1 < sql.Length && sql[close + 1] == c)))
                    close += sql[close] == c ? 2 : 1;
                masked.Append(c == '"' ? " X " : " '' ");
                i = Math.Min(close + 1, sql.Length);
            }
            else if (c == '-' && i + 1 < sql.Length && sql[i + 1] == '-')
            {
                int end = sql.IndexOfAny(['\r', '\n'], i);
                i = end < 0 ? sql.Length : end;
                masked.Append(' ');
            }
            else if (c == '/' && i + 1 < sql.Length && sql[i + 1] == '*')
            {
                int end = sql.IndexOf("*/", i + 2, StringComparison.Ordinal);
                i = end < 0 ? sql.Length : end + 2;
                masked.Append(' ');
            }
            else
            {
                masked.Append(char.ToUpperInvariant(c));
                i++;
            }
        }
        return masked.ToString().Trim();
    }
}
