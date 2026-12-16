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
    internal static class QueryExecutor
    {
        /// <summary>Statement types for 0x3812 (JTOpen JDSQLStatement.TYPE_*).</summary>
        public const short StatementTypeOther = 1, StatementTypeSelect = 2, StatementTypeCall = 3;

        // Copies a built request into a caller's buffer (the static writers below predate DbRequest).
        private static void CopyTo(DbRequest request, Memory<byte> buffer, out int length)
        {
            byte[] packet = request.ToArray();
            packet.CopyTo(buffer);
            length = packet.Length;
        }

        /// <summary>
        /// Formats a "Prepare and Describe" (0x1803) packet.
        /// This asks the database to compile a SQL statement and return its column definitions without executing it.
        /// </summary>
        public static void WritePrepareRequest(Memory<byte> buffer, int rpbId, string sql, string statementName, out int length)
            => CopyTo(PrepareRequest(rpbId, sql, statementName, StatementTypeSelect, describeParameters: false), buffer, out length);

        /// <summary>
        /// Builds a Prepare and Describe (0x1803) request: statement name, UTF-16 text,
        /// statement type, describe option, read-only open attributes and extended column
        /// descriptors (base table, schema and column, label, key flags). With
        /// <paramref name="describeParameters"/> the reply also describes the parameter
        /// markers (0x3813). No SQL package (0x3801/0x3804) unless one is named: see
        /// <see cref="WriteCreateRpb"/>.
        /// </summary>
        internal static DbRequest PrepareRequest(int rpbId, string sql, string statementName, short statementType, bool describeParameters, bool readOnly = true)
        {
            var ors = DbRequest.Ors.Diagnostics | DbRequest.Ors.DataFormat | DbRequest.Ors.ExtendedColumnDescriptors;
            if (describeParameters) ors |= DbRequest.Ors.ParameterMarkerFormat;
            var request = new DbRequest(0x1803, ors, rpbId)
                .AddName(0x3806, statementName)
                .AddStatementText(sql)
                .AddInt16(0x3812, statementType)
                .AddByte(0x380A, 0xD5);
            if (readOnly) request.AddByte(0x3809, 0x80); // open attributes: read only
            return request.AddByte(0x3829, 0xF1);         // extended column descriptors
        }

        /// <summary>
        /// Formats a "Create Request Parameter Block" (0x1D00) packet.
        /// This initializes tracking structures on the DB2 server for a new cursor/statement combination.
        /// Required before performing practically any SQL work.
        /// </summary>
        /// <remarks>
        /// No SQL package name or library (0x3804/0x3801) unless extended dynamic support
        /// is on. Naming a package makes the server use that *SQLPKG if it exists; one
        /// created by CRTSQLPKG rather than by the host server then fails cursor opens
        /// with SQL0827 ("not created using the QSQPRCED API"). Extended dynamic support
        /// creates its package through the host server first (Create Package, 0x180F).
        /// </remarks>
        public static void WriteCreateRpb(Memory<byte> buffer, int rpbId, string statementName, string cursorName, out int length)
            => CopyTo(CreateRpbRequest(rpbId, statementName, cursorName, package: null), buffer, out length);

        internal static DbRequest CreateRpbRequest(int rpbId, string statementName, string cursorName, SqlPackage? package)
        {
            // No reply, as JTOpen sends it (AS400JDBCStatement.syncRPB): an RPB that could not
            // be created fails the request that uses it.
            var request = new DbRequest(0x1D00, DbRequest.Ors.None, rpbId)
                .AddName(0x3806, statementName)
                .AddName(0x380B, cursorName);
            if (package != null)
                request.AddText(0x3804, package.Name).AddName(0x3801, package.Library);
            return request;
        }

        /// <summary>
        /// Formats a "Prepare and Execute" (0x180D) packet.
        /// Ideal for Non-Query modifications (INSERT/UPDATE/DELETE).
        /// The statement text is sent as UTF-16 (CCSID 13488, code point 0x3831), the same as
        /// <see cref="WritePrepareRequest"/>, so no client-side EBCDIC conversion can lose
        /// characters or turn a lookalike character into SQL syntax.
        /// </summary>
        public static void WritePrepareAndExecute(Memory<byte> buffer, int rpbId, string sql, string statementName, out int length)
            => CopyTo(PrepareAndExecuteRequest(rpbId, sql, statementName), buffer, out length);

        internal static DbRequest PrepareAndExecuteRequest(int rpbId, string sql, string statementName, short? statementType = null)
        {
            var request = new DbRequest(0x180D, DbRequest.Ors.Diagnostics, rpbId)
                .AddName(0x3806, statementName)
                .AddStatementText(sql);
            // A CALL says so, as JTOpen does, so the server keeps the procedure's result sets.
            if (statementType is { } type) request.AddInt16(0x3812, type);
            return request;
        }

        /// <summary>
        /// Builds an Execute (0x1805) request for the statement prepared in RPB
        /// <paramref name="rpbId"/>, with parameter marker data (0x381F) described by
        /// descriptor <paramref name="rpbId"/>. The reply's result data carries the output
        /// parameter values.
        /// </summary>
        internal static DbRequest ExecuteRequest(int rpbId, string statementName, ParameterSet? parameters)
        {
            var ors = DbRequest.Ors.Diagnostics;
            if (parameters != null) ors |= DbRequest.Ors.ResultData;
            var request = new DbRequest(0x1805, ors, rpbId, parameters != null ? rpbId : 0)
                .AddName(0x3806, statementName);
            if (parameters != null) request.Add(0x381F, parameters.Data);
            // Several rows of values: the parameter marker block indicator, as JTOpen sends it.
            if (parameters is { RowCount: > 1 }) request.AddInt16(0x3814, 0);
            return request;
        }

        /// <summary>
        /// Builds a Change Descriptor (0x1E00) request: the format (0x381E, extended) of the
        /// parameter marker data that follows, in descriptor <paramref name="descriptorHandle"/>.
        /// Like JTOpen, it asks for no reply.
        /// </summary>
        internal static DbRequest ChangeDescriptorRequest(int rpbId, int descriptorHandle, ParameterSet parameters)
            => new DbRequest(0x1E00, DbRequest.Ors.None, rpbId, descriptorHandle).Add(0x381E, parameters.Format);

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
            => CopyTo(OpenDescribeFetchRequest(rpbId, cursorName, null), buffer, out length);

        /// <summary>
        /// Builds an Open, Describe and Fetch (0x180E) request: cursor name, read-only open
        /// attributes, a blocking factor of 256 rows and, with parameters, the parameter
        /// marker data (0x381F) described by descriptor <paramref name="rpbId"/>.
        /// </summary>
        internal static DbRequest OpenDescribeFetchRequest(int rpbId, string cursorName, ParameterSet? parameters)
        {
            var request = new DbRequest(0x180E, DbRequest.Ors.Diagnostics | DbRequest.Ors.ResultData,
                    rpbId, parameters != null ? rpbId : 0)
                .AddName(0x380B, cursorName)
                .AddByte(0x3809, 0x80)    // open attributes: read only
                .AddInt32(0x380C, 256);   // blocking factor
            if (parameters != null) request.Add(0x381F, parameters.Data);
            return request;
        }

        /// <summary>
        /// Builds an Open, Describe and Fetch (0x180E) request for the next result set a
        /// procedure returned in RPB <paramref name="rpbId"/>. Unlike a query's open it asks
        /// for the data format too, since the result set was never prepared. JTOpen opens it
        /// with Open and Describe (0x1804) and then fetches; this saves the first fetch.
        /// </summary>
        internal static DbRequest OpenResultSetRequest(int rpbId)
            => new DbRequest(0x180E, DbRequest.Ors.Diagnostics | DbRequest.Ors.DataFormat | DbRequest.Ors.ResultData, rpbId)
                .AddByte(0x3809, 0x80)    // open attributes: read only
                .AddInt32(0x380C, 256);   // blocking factor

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
            int extendedDescriptors = -1;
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
                    case 0x3812: ParseSuperExtendedFormat(block, result.Columns, result); break;
                    case 0x3813:
                        if (!block.IsEmpty)
                        {
                            result.ParameterFormats = new List<ColumnDef>();
                            ParseSuperExtendedFormat(block, result.ParameterFormats, null);
                        }
                        break;
                    case 0x3806: ParseResultData(block, result, headerLength: 14, rowSizeOffset: 12, rowSizeIs32Bit: false); break;
                    case 0x380E: ParseResultData(block, result, headerLength: 20, rowSizeOffset: 16, rowSizeIs32Bit: true); break;
                    case 0x3811: extendedDescriptors = offset; break;
                }

                offset += ll;
            }

            // Applied last: the descriptors may arrive before the data format they describe.
            if (extendedDescriptors >= 0)
                ParseExtendedColumnDescriptors(reply, extendedDescriptors, result.Columns);
        }

        /// <summary>
        /// Reads the extended column descriptors (0x3811, JTOpen DBExtendedColumnDescriptors):
        /// column count (4), reserved (6), then 16 bytes per column (updatable (1),
        /// searchable (1), flags (2), offset (4) and length (4) of its variable data,
        /// reserved (4)). The variable data, at offsets counted from the parameter's LL,
        /// holds LL/CP items: base column name (0x3900), base table name (0x3901), label
        /// (0x3902, with a CCSID) and base table schema (0x3904).
        /// </summary>
        internal static void ParseExtendedColumnDescriptors(byte[] reply, int parameterOffset, List<ColumnDef> columns)
        {
            var parameter = reply.AsSpan(parameterOffset, BinaryPrimitives.ReadInt32BigEndian(reply.AsSpan(parameterOffset, 4)));
            if (parameter.Length < 16) return;
            int count = Math.Min(BinaryPrimitives.ReadInt32BigEndian(parameter.Slice(6, 4)), columns.Count);
            for (int i = 0; i < count; i++)
            {
                int fixedStart = 6 + 10 + i * 16;
                if (fixedStart + 16 > parameter.Length) break;
                var col = columns[i];
                var f = parameter.Slice(fixedStart, 16);
                col.Updatable = f[0] switch { 0xF0 => false, 0xF1 or 0xF2 => true, _ => null };
                col.Flags = (ExtendedColumnFlags)(BinaryPrimitives.ReadUInt16BigEndian(f.Slice(2, 2)) & 0xF000);
                int varOffset = BinaryPrimitives.ReadInt32BigEndian(f.Slice(4, 4));
                int varLength = BinaryPrimitives.ReadInt32BigEndian(f.Slice(8, 4));
                if (varLength <= 0 || varOffset < 0 || varOffset + varLength > parameter.Length) continue;

                for (int v = varOffset; v + 6 <= varOffset + varLength;)
                {
                    int itemLength = BinaryPrimitives.ReadInt32BigEndian(parameter.Slice(v, 4));
                    if (itemLength < 6 || v + itemLength > varOffset + varLength) break;
                    ushort code = BinaryPrimitives.ReadUInt16BigEndian(parameter.Slice(v + 4, 2));
                    var value = parameter.Slice(v + 6, itemLength - 6);
                    switch (code)
                    {
                        case 0x3900: col.BaseColumnName = ReadName(value, 37, i); break;
                        case 0x3901: col.BaseTableName = ReadName(value, 37, i); break;
                        case 0x3904: col.BaseSchemaName = ReadName(value, 37, i); break;
                        case 0x3902 when value.Length >= 2:
                            col.Label = ReadName(value.Slice(2), BinaryPrimitives.ReadUInt16BigEndian(value), i);
                            break;
                    }
                    v += itemLength;
                }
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
        private static void ParseSuperExtendedFormat(ReadOnlySpan<byte> block, List<ColumnDef> columns, QueryResult? result)
        {
            // A statement with no result columns (or no parameter markers) gets an empty block.
            if (block.Length == 0) return;
            Need(block, 16, "Super extended data format");
            int fields = BinaryPrimitives.ReadInt32BigEndian(block.Slice(4, 4));
            if (result != null) result.RowSize = BinaryPrimitives.ReadInt32BigEndian(block.Slice(12, 4));
            if (columns.Count > 0) return;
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
                    ParameterType = f[14],
                    LobMaxSize = BinaryPrimitives.ReadInt32BigEndian(f.Slice(26, 4)),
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

                columns.Add(col);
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
