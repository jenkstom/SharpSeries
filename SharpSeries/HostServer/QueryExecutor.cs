// This file is a derivative work of JTOpenLite (DatabaseConnection.java).
// Original source: https://github.com/IBM/JTOpen
// Copyright (C) 2011-2012 International Business Machines Corporation and others.
// Licensed under the IBM Public License v1.0.
// This file has been modified from the original.

using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using SharpSeries.Encoding;

namespace SharpSeries.HostServer
{
    /// <summary>
    /// A static helper class containing the low-level byte manipulation routines necessary 
    /// for speaking the host server protocol directly to an IBM i Database Host Server.
    /// This abstracts away the heavy lifting of framing packets and parsing raw hex replies.
    /// </summary>
    public static class QueryExecutor
    {
        /// <summary>
        /// Formats a "Prepare and Describe" (0x1803) packet.
        /// This asks the database to compile a SQL statement and return its column definitions without executing it.
        /// </summary>
        public static void WritePrepareRequest(Memory<byte> buffer, int rpbId, string sql, string statementName, out int length)
        {
            var sqlBytes = System.Text.Encoding.BigEndianUnicode.GetBytes(sql);
            int extSqlLL = 12 + sqlBytes.Length;
            
            var stmtNameBytes = CcsidConverter.GetBytes(37, statementName.PadRight(10, ' ').Substring(0, 10));
            int stmtNameLL = 10 + stmtNameBytes.Length;

            // No SQL package (0x3801/0x3804): see WriteCreateRpb.
            int parms = 6;
            length = 40 + stmtNameLL + extSqlLL + 8 + 7 + 7 + 7;
            
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(0, 4), (uint)length);
            buffer.Span[4] = 0; buffer.Span[5] = 0;
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(6, 2), 0xE004);
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(8, 4), 0);
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(12, 4), 1);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(16, 2), 20);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(18, 2), 0x1803);
            
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(20, 4), 0x88020000); 
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(24, 4), 0);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(28, 2), 1);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(30, 2), 1);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(32, 2), 0);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(34, 2), (ushort)rpbId);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(36, 2), 0);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(38, 2), (ushort)parms);
            
            int offset = 40;
            
            // P1: 0x3806 Statement Name (EBCDIC 37)
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(offset, 4), (uint)stmtNameLL);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+4, 2), 0x3806);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+6, 2), 37);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+8, 2), (ushort)stmtNameBytes.Length);
            stmtNameBytes.CopyTo(buffer.Span.Slice(offset+10, stmtNameBytes.Length));
            offset += stmtNameLL;

            // P2: 0x3831 Extended SQL Statement Text (CCSID 13488 = UTF-16BE, 4-byte length)
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(offset, 4), (uint)extSqlLL);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+4, 2), 0x3831);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+6, 2), 13488);
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(offset+8, 4), (uint)sqlBytes.Length);
            sqlBytes.CopyTo(buffer.Span.Slice(offset+12, sqlBytes.Length));
            offset += extSqlLL;

            // P3: 0x3812 SQL Statement Type = 2 (SELECT)
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(offset, 4), 8);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+4, 2), 0x3812);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+6, 2), 2);
            offset += 8;

            // P4: 0x380A Describe Option = 0xD5
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(offset, 4), 7);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+4, 2), 0x380A);
            buffer.Span[offset+6] = 0xD5; offset += 7;
            
            // P5: 0x3809 Open Attributes = 0x80 (READ_ONLY)
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(offset, 4), 7);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+4, 2), 0x3809);
            buffer.Span[offset+6] = 0x80; offset += 7;

            // P6: 0x3829 Extended Column Descriptor Option = 0xF1
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(offset, 4), 7);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+4, 2), 0x3829);
            buffer.Span[offset+6] = 0xF1; offset += 7;
        }

        /// <summary>
        /// Formats a "Create Request Parameter Block" (0x1D00) packet.
        /// This initializes tracking structures on the DB2 server for a new cursor/statement combination.
        /// Required before performing practically any SQL work.
        /// </summary>
        public static void WriteCreateRpb(Memory<byte> buffer, int rpbId, string statementName, string cursorName, out int length)
        {
            var stmtNameBytes = CcsidConverter.GetBytes(37, statementName.PadRight(10, ' ').Substring(0, 10));
            int stmtNameLL = 10 + stmtNameBytes.Length;
            var cursorNameBytes = CcsidConverter.GetBytes(37, cursorName.PadRight(10, ' ').Substring(0, 10));
            int cursorNameLL = 10 + cursorNameBytes.Length;
            
            // No SQL package name or library (0x3804/0x3801). Naming one makes the server
            // use that *SQLPKG if it exists; a package created by CRTSQLPKG rather than by
            // the host server then fails cursor opens with SQL0827 ("not created using the
            // QSQPRCED API"). JTOpen sends a package only with "extended dynamic" on,
            // after creating the package itself.
            int parms = 2;
            length = 40 + stmtNameLL + cursorNameLL;
            
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(0, 4), (uint)length);
            buffer.Span[4] = 0; buffer.Span[5] = 0;
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(6, 2), 0xE004);
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(8, 4), 0);
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(12, 4), 1);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(16, 2), 20);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(18, 2), 0x1D00); // 0x1D00 Action: Create RPB
            
            // Request server acknowledgment so we know the RPB is ready before proceeding.
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(20, 4), 0x80000000);
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(24, 4), 0);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(28, 2), 1);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(30, 2), 1);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(32, 2), 0);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(34, 2), (ushort)rpbId); // Assigning ID
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(36, 2), 0);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(38, 2), (ushort)parms);
            
            int offset = 40;
            
            // Parameter Mapping: Statement, Cursor
            
            // 0x3806 Prepare Statement Name
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(offset, 4), (uint)stmtNameLL);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+4, 2), 0x3806);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+6, 2), 37);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+8, 2), (ushort)stmtNameBytes.Length);
            stmtNameBytes.CopyTo(buffer.Span.Slice(offset+10, stmtNameBytes.Length));
            offset += stmtNameLL;

            // 0x380B Cursor Name
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(offset, 4), (uint)cursorNameLL);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+4, 2), 0x380B);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+6, 2), 37);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+8, 2), (ushort)cursorNameBytes.Length);
            cursorNameBytes.CopyTo(buffer.Span.Slice(offset+10, cursorNameBytes.Length));
            offset += cursorNameLL;
        }

        /// <summary>
        /// Formats a "Prepare and Execute" (0x180D) packet.
        /// Ideal for Non-Query modifications (INSERT/UPDATE/DELETE).
        /// The statement text is sent as UTF-16 (CCSID 13488, code point 0x3831), the same as
        /// <see cref="WritePrepareRequest"/>, so no client-side EBCDIC conversion can lose
        /// characters or turn a lookalike character into SQL syntax.
        /// </summary>
        public static void WritePrepareAndExecute(Memory<byte> buffer, int rpbId, string sql, string statementName, out int length)
        {
            var sqlBytes = System.Text.Encoding.BigEndianUnicode.GetBytes(sql);
            int extSqlLL = 12 + sqlBytes.Length; // 4 (LL) + 2 (CP) + 2 (CCSID) + 4 (Length)

            var stmtNameBytes = CcsidConverter.GetBytes(37, statementName.PadRight(10, ' ').Substring(0, 10));
            int stmtNameLL = 10 + stmtNameBytes.Length;

            int parms = 2; // Statement name and statement text
            length = 40 + stmtNameLL + extSqlLL;

            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(0, 4), (uint)length);
            buffer.Span[4] = 0; buffer.Span[5] = 0;
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(6, 2), 0xE004);
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(8, 4), 0);
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(12, 4), 1);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(16, 2), 20);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(18, 2), 0x180D); // Action: Prepare and Execute

            // ORS Bitmap - SEND_REPLY_IMMED (0x80) | SQLCA (0x02) = 0x82000000
            // SQLCA prompts DB2 to return success/fail structures natively within the response.
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(20, 4), 0x82000000);
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(24, 4), 0);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(28, 2), 1);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(30, 2), 1);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(32, 2), 0);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(34, 2), (ushort)rpbId);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(36, 2), 0);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(38, 2), (ushort)parms);

            int offset = 40;

            // 0x3806 Prepare Statement Name
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(offset, 4), (uint)stmtNameLL);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+4, 2), 0x3806);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+6, 2), 37);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+8, 2), (ushort)stmtNameBytes.Length);
            stmtNameBytes.CopyTo(buffer.Span.Slice(offset+10, stmtNameBytes.Length));
            offset += stmtNameLL;

            // 0x3831 Extended SQL Statement Text (CCSID 13488 = UTF-16BE, 4-byte length)
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(offset, 4), (uint)extSqlLL);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+4, 2), 0x3831);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+6, 2), 13488);
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(offset+8, 4), (uint)sqlBytes.Length);
            sqlBytes.CopyTo(buffer.Span.Slice(offset+12, sqlBytes.Length));
            offset += extSqlLL;
        }

        /// <summary>
        /// Size of a request buffer large enough for any statement packet carrying
        /// <paramref name="sql"/> as UTF-16 text plus the fixed parameters.
        /// </summary>
        public static int StatementBufferSize(string sql) => 1024 + sql.Length * 2;

        /// <summary>
        /// A network response parser specifically hunting for an SQL Communications Area (SQLCA) block within a reply.
        /// Extracts the integer representing rows updated/inserted/deleted by a Non-Query command.
        /// </summary>
        public static int ParseUpdateCount(byte[] reply)
        {
            if (reply.Length < 40) return -1;

            int length = BinaryPrimitives.ReadInt32BigEndian(reply.AsSpan(0, 4));
            int offset = 40; // Skip envelope header

            // Walk the linked list of Length-Length-Code-Point (LLCP) network attributes
            while (offset + 6 <= reply.Length && offset < length)
            {
                int ll = BinaryPrimitives.ReadInt32BigEndian(reply.AsSpan(offset, 4)); // LL (Length)
                if (ll < 6 || offset + ll > reply.Length) break;

                int cp = BinaryPrimitives.ReadUInt16BigEndian(reply.AsSpan(offset+4, 2)); // CP (Code Point flag)

                // 0x3807 corresponds to a returned SQLCA block.
                if (cp == 0x3807 && ll >= 6 + 108)
                {
                    int dataStart = offset + 6;
                    // According to IBM i specifications, the "Row Count" in an SQLCA starts 104 bytes into the block structure
                    return BinaryPrimitives.ReadInt32BigEndian(reply.AsSpan(dataStart + 104, 4));
                }

                offset += ll; // Advance to next attribute
            }

            return -1;
        }

        /// <summary>
        /// Formats an "Open, Describe, and Fetch" (0x180E) packet.
        /// Instructs the server to open an existing cursor previously linked to a Prepared Statement,
        /// then retrieve the First N Rows of its execution result set.
        /// </summary>
        public static void WriteOpenDescribeFetch(Memory<byte> buffer, int rpbId, string cursorName, out int length)
        {
            var cursorNameBytes = CcsidConverter.GetBytes(37, cursorName.PadRight(10, ' ').Substring(0, 10));
            int cursorNameLL = 10 + cursorNameBytes.Length;

            int parms = 3;
            length = 40 + cursorNameLL + 7 + 10;
            
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(0, 4), (uint)length);
            buffer.Span[4] = 0; buffer.Span[5] = 0;
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(6, 2), 0xE004);
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(8, 4), 0);
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(12, 4), 1);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(16, 2), 20);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(18, 2), 0x180E); // Action: Open Describe Fetch
            
            // ORS Bitmap - 0x86000000 = Return Immediate, Request Result Data blocks, Request Server SQLCA 
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(20, 4), 0x86000000); 
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(24, 4), 0);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(28, 2), 1);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(30, 2), 1);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(32, 2), 0);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(34, 2), (ushort)rpbId); // Matching previous RPB!
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(36, 2), 0);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(38, 2), (ushort)parms);
            
            int offset = 40;

            // 0x380B Cursor Name
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(offset, 4), (uint)cursorNameLL);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+4, 2), 0x380B);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+6, 2), 37);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+8, 2), (ushort)cursorNameBytes.Length);
            cursorNameBytes.CopyTo(buffer.Span.Slice(offset+10, cursorNameBytes.Length));
            offset += cursorNameLL;

            // 0x3809 Open Attributes (0x80 = READ_ONLY hint to DB2 Engine)
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(offset, 4), 7);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+4, 2), 0x3809);
            buffer.Span[offset+6] = 0x80; offset += 7;

            // 0x380C Blocking Factor: Request up to 256 rows directly in the reply to save latency
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(offset, 4), 10);
            BinaryPrimitives.WriteUInt16BigEndian(buffer.Span.Slice(offset+4, 2), 0x380C);
            BinaryPrimitives.WriteUInt32BigEndian(buffer.Span.Slice(offset+6, 4), 256); offset += 10;
        }

        /// <summary>
        /// Reads the data format (column descriptions) and result data (rows) out of a reply.
        /// Handles the original (0x3805), extended (0x380C) and super extended (0x3812)
        /// formats with JTOpen's layouts (DBOriginalDataFormat, DBExtendedDataFormat,
        /// DBSuperExtendedDataFormat), and original (0x3806) and extended (0x380E) result data.
        /// A block that is truncated or inconsistent throws <see cref="InvalidDataException"/>
        /// rather than yielding fewer rows or unnamed columns.
        /// </summary>
        public static void ParseFormatAndResults(byte[] reply, QueryResult result)
        {
            if (reply.Length < 40) throw new InvalidDataException($"Reply is too short ({reply.Length} bytes).");

            int offset = 40; // Step over header and template
            while (offset + 6 <= reply.Length)
            {
                int ll = BinaryPrimitives.ReadInt32BigEndian(reply.AsSpan(offset, 4));
                if (ll < 6 || ll > reply.Length - offset)
                    throw new InvalidDataException($"Reply parameter at offset {offset} declares {ll} bytes; {reply.Length - offset} remain.");

                int cp = BinaryPrimitives.ReadUInt16BigEndian(reply.AsSpan(offset + 4, 2));
                var block = new ReadOnlySpan<byte>(reply, offset + 6, ll - 6);

                switch (cp)
                {
                    case 0x3805: ParseOriginalFormat(block, result); break;
                    case 0x380C: ParseExtendedFormat(block, result); break;
                    case 0x3812: ParseSuperExtendedFormat(block, result); break;
                    case 0x3806: ParseResultData(block, result, headerLength: 14, rowSizeOffset: 12, rowSizeIs32Bit: false); break;
                    case 0x380E: ParseResultData(block, result, headerLength: 20, rowSizeOffset: 16, rowSizeIs32Bit: true); break;
                }

                offset += ll;
            }
        }

        private static void Need(ReadOnlySpan<byte> block, int length, string what)
        {
            if (block.Length < length)
                throw new InvalidDataException($"{what} is truncated: {block.Length} bytes, {length} needed.");
        }

        private static string ReadName(ReadOnlySpan<byte> bytes, int ccsid, int index)
        {
            if (bytes.IsEmpty) return "";
            try { return CcsidConverter.GetString(ccsid, bytes).TrimEnd(' '); }
            catch (NotSupportedException) { return CcsidConverter.GetString(37, bytes).TrimEnd(' '); }
        }

        // Original data format: header of 8 bytes (consistency token, field count (2),
        // record size (2)), then 54-byte field descriptions starting with their own length.
        private static void ParseOriginalFormat(ReadOnlySpan<byte> block, QueryResult result)
        {
            Need(block, 8, "Data format");
            int fields = BinaryPrimitives.ReadUInt16BigEndian(block.Slice(4, 2));
            result.RowSize = BinaryPrimitives.ReadUInt16BigEndian(block.Slice(6, 2));
            if (result.Columns.Count > 0) return;
            Need(block, 8 + fields * 54, "Data format");

            for (int i = 0; i < fields; i++)
            {
                var f = block.Slice(8 + i * 54, 54);
                int nameLength = BinaryPrimitives.ReadUInt16BigEndian(f.Slice(20, 2));
                if (24 + nameLength > f.Length) throw new InvalidDataException($"Column {i} name overruns its description.");
                result.Columns.Add(new ColumnDef
                {
                    Type = BinaryPrimitives.ReadUInt16BigEndian(f.Slice(2, 2)),
                    Length = BinaryPrimitives.ReadUInt16BigEndian(f.Slice(4, 2)),
                    Scale = BinaryPrimitives.ReadInt16BigEndian(f.Slice(6, 2)),
                    Precision = BinaryPrimitives.ReadInt16BigEndian(f.Slice(8, 2)),
                    Ccsid = BinaryPrimitives.ReadUInt16BigEndian(f.Slice(10, 2)),
                    Name = ReadName(f.Slice(24, nameLength), BinaryPrimitives.ReadUInt16BigEndian(f.Slice(22, 2)), i),
                });
            }
        }

        // Extended data format: 16-byte header (field count and record size as 4-byte
        // values at 4 and 12), then 64-byte field descriptions holding the name inline.
        private static void ParseExtendedFormat(ReadOnlySpan<byte> block, QueryResult result)
        {
            Need(block, 16, "Extended data format");
            int fields = BinaryPrimitives.ReadInt32BigEndian(block.Slice(4, 4));
            result.RowSize = BinaryPrimitives.ReadInt32BigEndian(block.Slice(12, 4));
            if (result.Columns.Count > 0) return;
            if (fields < 0) throw new InvalidDataException($"Extended data format declares {fields} fields.");
            Need(block, 16 + fields * 64, "Extended data format");

            for (int i = 0; i < fields; i++)
            {
                var f = block.Slice(16 + i * 64, 64);
                int nameLength = BinaryPrimitives.ReadInt16BigEndian(f.Slice(30, 2));
                if (nameLength < 0 || 34 + nameLength > f.Length) throw new InvalidDataException($"Column {i} name overruns its description.");
                result.Columns.Add(new ColumnDef
                {
                    Type = BinaryPrimitives.ReadUInt16BigEndian(f.Slice(2, 2)),
                    Length = BinaryPrimitives.ReadInt32BigEndian(f.Slice(4, 4)),
                    Scale = BinaryPrimitives.ReadInt16BigEndian(f.Slice(8, 2)),
                    Precision = BinaryPrimitives.ReadInt16BigEndian(f.Slice(10, 2)),
                    Ccsid = BinaryPrimitives.ReadUInt16BigEndian(f.Slice(12, 2)),
                    Name = ReadName(f.Slice(34, nameLength), BinaryPrimitives.ReadUInt16BigEndian(f.Slice(32, 2)), i),
                });
            }
        }

        // Super extended data format: 16-byte header, 48-byte fixed field descriptions,
        // and per field an offset/length (at 32/36 of its description) to variable
        // LL/CP items; 0x3840 holds the column name (CCSID (2) then the name).
        private static void ParseSuperExtendedFormat(ReadOnlySpan<byte> block, QueryResult result)
        {
            Need(block, 16, "Super extended data format");
            int fields = BinaryPrimitives.ReadInt32BigEndian(block.Slice(4, 4));
            result.RowSize = BinaryPrimitives.ReadInt32BigEndian(block.Slice(12, 4));
            if (result.Columns.Count > 0) return;
            if (fields < 0) throw new InvalidDataException($"Super extended data format declares {fields} fields.");
            Need(block, 16 + fields * 48, "Super extended data format");

            for (int i = 0; i < fields; i++)
            {
                int fixedStart = 16 + i * 48;
                var f = block.Slice(fixedStart, 48);
                var col = new ColumnDef
                {
                    Type = BinaryPrimitives.ReadUInt16BigEndian(f.Slice(2, 2)),
                    Length = BinaryPrimitives.ReadInt32BigEndian(f.Slice(4, 4)),
                    Scale = BinaryPrimitives.ReadInt16BigEndian(f.Slice(8, 2)),
                    Precision = BinaryPrimitives.ReadInt16BigEndian(f.Slice(10, 2)),
                    Ccsid = BinaryPrimitives.ReadUInt16BigEndian(f.Slice(12, 2)),
                };

                int varStart = fixedStart + BinaryPrimitives.ReadInt32BigEndian(f.Slice(32, 4));
                int varLength = BinaryPrimitives.ReadInt32BigEndian(f.Slice(36, 4));
                if (varLength < 0 || varStart < 0 || varStart + varLength > block.Length)
                    throw new InvalidDataException($"Column {i} variable information lies outside the data format.");

                for (int v = varStart; v + 8 <= varStart + varLength;)
                {
                    int itemLength = BinaryPrimitives.ReadInt32BigEndian(block.Slice(v, 4));
                    if (itemLength < 8 || v + itemLength > varStart + varLength)
                        throw new InvalidDataException($"Column {i} variable item at {v} is malformed.");
                    if (BinaryPrimitives.ReadUInt16BigEndian(block.Slice(v + 4, 2)) == 0x3840)
                        col.Name = ReadName(block.Slice(v + 8, itemLength - 8), BinaryPrimitives.ReadUInt16BigEndian(block.Slice(v + 6, 2)), i);
                    v += itemLength;
                }

                result.Columns.Add(col);
            }
        }

        // Result data: consistency token (4), row count (4), column count (2), indicator
        // size (2), then the row size; then every row's indicators, then every row's data.
        private static void ParseResultData(ReadOnlySpan<byte> block, QueryResult result, int headerLength, int rowSizeOffset, bool rowSizeIs32Bit)
        {
            if (block.IsEmpty) return; // the server sends an empty result data parameter when no rows follow
            Need(block, headerLength, "Result data");
            int rowCount = BinaryPrimitives.ReadInt32BigEndian(block.Slice(4, 4));
            int columnCount = BinaryPrimitives.ReadUInt16BigEndian(block.Slice(8, 2));
            int indicatorSize = BinaryPrimitives.ReadUInt16BigEndian(block.Slice(10, 2));
            int rowSize = rowSizeIs32Bit
                ? BinaryPrimitives.ReadInt32BigEndian(block.Slice(rowSizeOffset, 4))
                : BinaryPrimitives.ReadUInt16BigEndian(block.Slice(rowSizeOffset, 2));

            if (rowCount < 0 || rowSize < 0 || (indicatorSize is not (0 or 2 or 4)))
                throw new InvalidDataException($"Result data header is invalid: {rowCount} rows of {rowSize} bytes, indicator size {indicatorSize}.");
            if (rowCount > 0 && result.Columns.Count > 0 && columnCount != result.Columns.Count)
                throw new InvalidDataException($"Result data has {columnCount} columns; the data format described {result.Columns.Count}.");

            long indicatorBytes = (long)rowCount * columnCount * indicatorSize;
            long dataBytes = (long)rowCount * rowSize;
            if (headerLength + indicatorBytes + dataBytes > block.Length)
                throw new InvalidDataException(
                    $"Result data is truncated: {rowCount} rows need {headerLength + indicatorBytes + dataBytes} bytes, the block holds {block.Length}.");

            if (rowSize > 0) result.RowSize = rowSize;

            int indicatorOffset = headerLength;
            int dataOffset = headerLength + (int)indicatorBytes;
            for (int i = 0; i < rowCount; i++)
            {
                if (indicatorSize > 0)
                {
                    int[] indicators = new int[columnCount];
                    for (int j = 0; j < columnCount; j++, indicatorOffset += indicatorSize)
                    {
                        indicators[j] = indicatorSize == 2
                            ? BinaryPrimitives.ReadInt16BigEndian(block.Slice(indicatorOffset, 2))
                            : BinaryPrimitives.ReadInt32BigEndian(block.Slice(indicatorOffset, 4));
                    }
                    result.NullIndicators.Add(indicators);
                }

                result.Rows.Add(block.Slice(dataOffset, rowSize).ToArray());
                dataOffset += rowSize;
            }
        }
    }
}
