// The SCS control lengths below follow JTOpen (NPDataAnalyzer.java).
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 1997-2003 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.

using System.Text;
using SharpSeries.Encoding;

namespace SharpSeries.Printing;

/// <summary>
/// Helpers for spooled file data: turn SNA Character String (*SCS) data, the default
/// printer data type on IBM i, into plain text.
/// </summary>
public static class SpooledFiles
{
    /// <summary>
    /// Converts *SCS data to text lines: control sequences are interpreted (new line,
    /// carriage return, line feed, form feed, absolute and relative print position) or
    /// skipped, and text is decoded from EBCDIC with <paramref name="ccsid"/>. Pages
    /// follow each other; trailing blanks are trimmed.
    /// </summary>
    public static List<string> ScsToLines(ReadOnlySpan<byte> scs, int ccsid = 37)
    {
        var lines = new List<string>();
        foreach (var page in ScsToPages(scs, ccsid)) lines.AddRange(page);
        return lines;
    }

    /// <summary>
    /// Converts *SCS data to pages of text lines (see <see cref="ScsToLines"/>). A form
    /// feed starts a new page; empty trailing lines of each page are dropped.
    /// </summary>
    public static List<List<string>> ScsToPages(ReadOnlySpan<byte> scs, int ccsid = 37)
    {
        var pages = new List<List<string>>();
        var page = new List<StringBuilder>();
        int line = 0, col = 0;
        var text = new List<byte>();
        int textLine = 0, textCol = 0;

        void FlushText()
        {
            if (text.Count == 0) return;
            string s = CcsidConverter.GetString(ccsid, text.ToArray());
            while (page.Count <= textLine) page.Add(new StringBuilder());
            var sb = page[textLine];
            if (sb.Length < textCol) sb.Append(' ', textCol - sb.Length);
            for (int k = 0; k < s.Length; k++)
            {
                int at = textCol + k;
                if (at < sb.Length) sb[at] = s[k]; else sb.Append(s[k]);
            }
            text.Clear();
        }

        void Move(int newLine, int newCol)
        {
            FlushText();
            line = Math.Max(0, newLine);
            col = Math.Max(0, newCol);
        }

        void NewPage()
        {
            FlushText();
            pages.Add(Finish(page));
            page = new List<StringBuilder>();
            line = 0;
            col = 0;
        }

        bool pageHasContent = false;
        int i = 0;
        while (i < scs.Length)
        {
            byte b = scs[i];
            if (b >= 0x40)
            {
                if (text.Count == 0) { textLine = line; textCol = col; }
                text.Add(b);
                col++;
                pageHasContent = true;
                i++;
                continue;
            }

            switch (b)
            {
                case 0x15: // NL: new line
                case 0x06: // RNL: required new line
                    Move(line + 1, 0);
                    i++;
                    break;
                case 0x0D: // CR: carriage return
                    Move(line, 0);
                    i++;
                    break;
                case 0x25: // LF: line feed
                    Move(line + 1, col);
                    i++;
                    break;
                case 0x0C: // FF: form feed
                case 0x3A: // RFF: required form feed
                    // A form feed at the very start opens the first page.
                    if (pageHasContent || pages.Count > 0) NewPage();
                    else Move(0, 0);
                    pageHasContent = false;
                    i++;
                    break;
                case 0x05: // HT: horizontal tab, treated as one blank
                    Move(line, col + 1);
                    i++;
                    break;
                case 0x34: // PP: presentation position (3 bytes)
                    if (i + 2 < scs.Length)
                    {
                        int v = scs[i + 2];
                        switch (scs[i + 1])
                        {
                            case 0xC0: Move(line, v - 1); break;           // absolute horizontal
                            case 0xC8: Move(line, col + v); break;         // relative horizontal
                            case 0xC4: Move(v - 1, col); break;            // absolute vertical
                            case 0x4C: Move(line + v, col); break;         // relative vertical
                        }
                    }
                    i += 3;
                    break;
                case 0x2B: // CSP: class, count, parameters; total length = count + 2
                    if (i + 2 < scs.Length && scs[i + 1] is 0xC1 or 0xC2 or 0xC6 or 0xC8 or 0xD1 or 0xD2 or 0xD3 or 0xD4 or 0xFD)
                        i += 2 + Math.Max(1, (int)scs[i + 2]);
                    else
                        i += 2;
                    break;
                case 0x28: // SA: set attribute (3 bytes)
                    i += 3;
                    break;
                case 0x03: // ASCII transparency / transparent data: length then data
                case 0x35:
                    i += 2 + (i + 1 < scs.Length ? scs[i + 1] : 0);
                    break;
                case 0x04: // vertical channel select
                    i += 2;
                    break;
                default: // other one-byte controls (BS, VT, SUB, ...) are skipped
                    i++;
                    break;
            }
        }
        FlushText();
        if (page.Count > 0 || pages.Count == 0) pages.Add(Finish(page));
        return pages;
    }

    private static List<string> Finish(List<StringBuilder> page)
    {
        var lines = page.Select(sb => sb.ToString().TrimEnd()).ToList();
        while (lines.Count > 0 && lines[^1].Length == 0) lines.RemoveAt(lines.Count - 1);
        return lines;
    }
}
