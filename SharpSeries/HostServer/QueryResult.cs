using System.Collections.Generic;
namespace SharpSeries.HostServer
{
    internal class QueryResult
    {
        public int RowSize;
        public List<ColumnDef> Columns = new();
        public List<byte[]> Rows = new();
        public List<int[]> NullIndicators = new();

        /// <summary>Name of the server-side cursor that produced these rows.</summary>
        public string? CursorName;

        /// <summary>Request Parameter Block that owns the cursor; fetch and close use it.</summary>
        public int RpbId;

        /// <summary>True once the server has sent the final block of rows.</summary>
        public bool IsLastBlock = true;

        /// <summary>True when the server closed the cursor itself after the last block.</summary>
        public bool CursorClosedByServer;

        /// <summary>The parameter markers as the server described them (0x3813), if asked for.</summary>
        public List<ColumnDef>? ParameterFormats;

        /// <summary>
        /// True when the RPB belongs to a prepared command and outlives this cursor: closing
        /// the reader closes the cursor but leaves the statement on the server.
        /// </summary>
        public bool StatementKept;
    }

    /// <summary>
    /// A statement prepared on the server and kept in its own RPB, so that it runs again
    /// with a single Execute or Open request (<c>Db2Command.Prepare</c>).
    /// </summary>
    internal sealed class ServerStatement
    {
        public ServerStatement(HostServerConnectionManager session, int rpbId, string sql, short statementType)
        {
            Session = session;
            LeaseGeneration = session.LeaseGeneration;
            RpbId = rpbId;
            Sql = sql;
            StatementType = statementType;
        }

        /// <summary>The session that holds the RPB.</summary>
        public HostServerConnectionManager Session { get; }

        /// <summary>The lease of the session it was prepared under; another lease never sees it.</summary>
        public int LeaseGeneration { get; }

        public int RpbId { get; }
        public string Sql { get; }
        public short StatementType { get; }
        public string StatementName => $"S{RpbId:D6}";
        public string CursorName => $"C{RpbId:D6}";

        /// <summary>The result columns and row size, for a query.</summary>
        public List<ColumnDef> Columns { get; } = new();
        public int RowSize { get; set; }

        /// <summary>The parameter markers as the server described them.</summary>
        public List<ColumnDef>? ParameterFormats { get; set; }
    }

    /// <summary>An SQL package (*SQLPKG) the server keeps prepared statements in.</summary>
    internal sealed record SqlPackage(string Name, string Library);

    internal class ColumnDef
    {
        public string Name = "";
        public int Type;
        public int Length;
        public int Ccsid;
        public int Scale;
        public int Precision;

        /// <summary>For a LOB or LOB locator, the declared maximum size (super extended formats only).</summary>
        public int LobMaxSize;

        /// <summary>For a parameter marker: 0xF0 input, 0xF1 output, 0xF2 input/output; 0 otherwise.</summary>
        public byte ParameterType;

        /// <summary>The column of the base table this result column reads, if the server said (extended column descriptors).</summary>
        public string? BaseColumnName;

        /// <summary>The base table, if the server said.</summary>
        public string? BaseTableName;

        /// <summary>The base table's schema, if the server said.</summary>
        public string? BaseSchemaName;

        /// <summary>The column's label (LABEL ON), if it has one.</summary>
        public string? Label;

        /// <summary>
        /// Whether the result column can be updated through the cursor: null if unknown.
        /// From the extended column descriptors.
        /// </summary>
        public bool? Updatable;

        /// <summary>
        /// The extended column descriptor flags (identity column, part of an index, part of
        /// a unique index), or null if the server sent none.
        /// </summary>
        public ExtendedColumnFlags? Flags;
    }

    /// <summary>Column attributes from the server's extended column descriptors.</summary>
    [System.Flags]
    internal enum ExtendedColumnFlags
    {
        None = 0,
        Identity = 0x8000,
        PartOfIndex = 0x4000,
        LoneUniqueIndex = 0x2000,
        PartOfUniqueIndex = 0x1000,
    }
}
