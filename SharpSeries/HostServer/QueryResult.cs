using System.Collections.Generic;
namespace SharpSeries.HostServer
{
    public class QueryResult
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
    }

    public class ColumnDef
    {
        public string Name = "";
        public int Type;
        public int Length;
        public int Ccsid;
        public int Scale;
        public int Precision;
    }
}
