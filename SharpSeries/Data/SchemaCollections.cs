using System.Data;
using System.Data.Common;
using System.Globalization;

namespace SharpSeries.Data;

/// <summary>
/// The collections <see cref="Db2Connection.GetSchema(string, string?[])"/> returns: the
/// standard ADO.NET metadata collections, and catalog collections read from the QSYS2
/// catalog views. Restrictions are matched exactly (catalog names are stored upper-case
/// unless they were created delimited); a null restriction matches everything.
/// </summary>
internal static class SchemaCollections
{
    private sealed record Collection(string Name, string[] Restrictions, string Select, string[] RestrictionColumns, string OrderBy);

    private static readonly Collection[] Catalog =
    {
        new("Schemas", new[] { "SCHEMA_NAME" },
            "SELECT SCHEMA_NAME, SYSTEM_SCHEMA_NAME, SCHEMA_OWNER, SCHEMA_TEXT FROM QSYS2.SYSSCHEMAS",
            new[] { "SCHEMA_NAME" }, "SCHEMA_NAME"),
        new("Tables", new[] { "TABLE_SCHEMA", "TABLE_NAME", "TABLE_TYPE" },
            "SELECT TABLE_SCHEMA, TABLE_NAME, CASE TABLE_TYPE WHEN 'T' THEN 'TABLE' WHEN 'P' THEN 'TABLE' WHEN 'V' THEN 'VIEW' WHEN 'A' THEN 'ALIAS' WHEN 'M' THEN 'MATERIALIZED QUERY TABLE' WHEN 'L' THEN 'LOGICAL FILE' ELSE TABLE_TYPE END AS TABLE_TYPE, SYSTEM_TABLE_SCHEMA, SYSTEM_TABLE_NAME, TABLE_TEXT FROM QSYS2.SYSTABLES",
            new[] { "TABLE_SCHEMA", "TABLE_NAME", "CASE TABLE_TYPE WHEN 'T' THEN 'TABLE' WHEN 'P' THEN 'TABLE' WHEN 'V' THEN 'VIEW' WHEN 'A' THEN 'ALIAS' WHEN 'M' THEN 'MATERIALIZED QUERY TABLE' WHEN 'L' THEN 'LOGICAL FILE' ELSE TABLE_TYPE END" },
            "TABLE_SCHEMA, TABLE_NAME"),
        new("Columns", new[] { "TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME" },
            "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, ORDINAL_POSITION, DATA_TYPE, LENGTH, NUMERIC_SCALE, IS_NULLABLE, COLUMN_DEFAULT, CCSID, IS_IDENTITY, SYSTEM_COLUMN_NAME, COLUMN_TEXT FROM QSYS2.SYSCOLUMNS",
            new[] { "TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME" }, "TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION"),
        new("Views", new[] { "TABLE_SCHEMA", "TABLE_NAME" },
            "SELECT TABLE_SCHEMA, TABLE_NAME, IS_UPDATABLE, CHECK_OPTION, VIEW_DEFINITION FROM QSYS2.SYSVIEWS",
            new[] { "TABLE_SCHEMA", "TABLE_NAME" }, "TABLE_SCHEMA, TABLE_NAME"),
        new("Procedures", new[] { "ROUTINE_SCHEMA", "ROUTINE_NAME" },
            "SELECT ROUTINE_SCHEMA, ROUTINE_NAME, SPECIFIC_SCHEMA, SPECIFIC_NAME, ROUTINE_BODY, EXTERNAL_NAME, IN_PARMS, OUT_PARMS, INOUT_PARMS, RESULT_SETS FROM QSYS2.SYSPROCS",
            new[] { "ROUTINE_SCHEMA", "ROUTINE_NAME" }, "ROUTINE_SCHEMA, ROUTINE_NAME"),
        new("ProcedureParameters", new[] { "SPECIFIC_SCHEMA", "SPECIFIC_NAME", "PARAMETER_NAME" },
            "SELECT SPECIFIC_SCHEMA, SPECIFIC_NAME, ORDINAL_POSITION, PARAMETER_MODE, PARAMETER_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, NUMERIC_SCALE, IS_NULLABLE FROM QSYS2.SYSPARMS",
            new[] { "SPECIFIC_SCHEMA", "SPECIFIC_NAME", "PARAMETER_NAME" }, "SPECIFIC_SCHEMA, SPECIFIC_NAME, ORDINAL_POSITION"),
        new("Indexes", new[] { "TABLE_SCHEMA", "TABLE_NAME", "INDEX_NAME" },
            "SELECT INDEX_SCHEMA, INDEX_NAME, TABLE_SCHEMA, TABLE_NAME, IS_UNIQUE, COLUMN_COUNT, SYSTEM_INDEX_NAME FROM QSYS2.SYSINDEXES",
            new[] { "TABLE_SCHEMA", "TABLE_NAME", "INDEX_NAME" }, "TABLE_SCHEMA, TABLE_NAME, INDEX_NAME"),
        new("IndexColumns", new[] { "TABLE_SCHEMA", "TABLE_NAME", "INDEX_NAME" },
            "SELECT I.INDEX_SCHEMA, I.INDEX_NAME, I.TABLE_SCHEMA, I.TABLE_NAME, K.COLUMN_NAME, K.ORDINAL_POSITION, K.ORDERING FROM QSYS2.SYSINDEXES I JOIN QSYS2.SYSKEYS K ON K.INDEX_SCHEMA = I.INDEX_SCHEMA AND K.INDEX_NAME = I.INDEX_NAME",
            new[] { "I.TABLE_SCHEMA", "I.TABLE_NAME", "I.INDEX_NAME" }, "I.TABLE_SCHEMA, I.TABLE_NAME, I.INDEX_NAME, K.ORDINAL_POSITION"),
        new("PrimaryKeys", new[] { "TABLE_SCHEMA", "TABLE_NAME" },
            "SELECT C.TABLE_SCHEMA, C.TABLE_NAME, C.CONSTRAINT_SCHEMA, C.CONSTRAINT_NAME, K.COLUMN_NAME, K.ORDINAL_POSITION FROM QSYS2.SYSCST C JOIN QSYS2.SYSKEYCST K ON K.CONSTRAINT_SCHEMA = C.CONSTRAINT_SCHEMA AND K.CONSTRAINT_NAME = C.CONSTRAINT_NAME WHERE C.CONSTRAINT_TYPE = 'PRIMARY KEY'",
            new[] { "C.TABLE_SCHEMA", "C.TABLE_NAME" }, "C.TABLE_SCHEMA, C.TABLE_NAME, K.ORDINAL_POSITION"),
        new("ForeignKeys", new[] { "TABLE_SCHEMA", "TABLE_NAME", "CONSTRAINT_NAME" },
            "SELECT C.CONSTRAINT_SCHEMA, C.CONSTRAINT_NAME, C.TABLE_SCHEMA, C.TABLE_NAME, R.UNIQUE_CONSTRAINT_SCHEMA, R.UNIQUE_CONSTRAINT_NAME, U.TABLE_SCHEMA AS REFERENCED_TABLE_SCHEMA, U.TABLE_NAME AS REFERENCED_TABLE_NAME, R.UPDATE_RULE, R.DELETE_RULE FROM QSYS2.SYSCST C JOIN QSYS2.SYSREFCST R ON R.CONSTRAINT_SCHEMA = C.CONSTRAINT_SCHEMA AND R.CONSTRAINT_NAME = C.CONSTRAINT_NAME JOIN QSYS2.SYSCST U ON U.CONSTRAINT_SCHEMA = R.UNIQUE_CONSTRAINT_SCHEMA AND U.CONSTRAINT_NAME = R.UNIQUE_CONSTRAINT_NAME",
            new[] { "C.TABLE_SCHEMA", "C.TABLE_NAME", "C.CONSTRAINT_NAME" }, "C.TABLE_SCHEMA, C.TABLE_NAME, C.CONSTRAINT_NAME"),
    };

    private static readonly (string Name, Type Type, DbType DbType, int Size, string CreateFormat, string? Params, bool Fixed)[] Types =
    {
        ("SMALLINT", typeof(short), DbType.Int16, 5, "SMALLINT", null, true),
        ("INTEGER", typeof(int), DbType.Int32, 10, "INTEGER", null, true),
        ("BIGINT", typeof(long), DbType.Int64, 19, "BIGINT", null, true),
        ("DECIMAL", typeof(decimal), DbType.Decimal, 63, "DECIMAL({0},{1})", "precision,scale", true),
        ("NUMERIC", typeof(decimal), DbType.Decimal, 63, "NUMERIC({0},{1})", "precision,scale", true),
        ("REAL", typeof(float), DbType.Single, 7, "REAL", null, true),
        ("DOUBLE", typeof(double), DbType.Double, 15, "DOUBLE", null, true),
        ("DECFLOAT", typeof(decimal), DbType.Decimal, 34, "DECFLOAT({0})", "precision", true),
        ("CHAR", typeof(string), DbType.StringFixedLength, 32765, "CHAR({0})", "length", true),
        ("VARCHAR", typeof(string), DbType.String, 32739, "VARCHAR({0})", "max length", false),
        ("GRAPHIC", typeof(string), DbType.StringFixedLength, 16382, "GRAPHIC({0}) CCSID 1200", "length", true),
        ("VARGRAPHIC", typeof(string), DbType.String, 16369, "VARGRAPHIC({0}) CCSID 1200", "max length", false),
        ("CLOB", typeof(string), DbType.String, 2147483647, "CLOB({0})", "max length", false),
        ("DBCLOB", typeof(string), DbType.String, 1073741823, "DBCLOB({0}) CCSID 1200", "max length", false),
        ("BINARY", typeof(byte[]), DbType.Binary, 32765, "BINARY({0})", "length", true),
        ("VARBINARY", typeof(byte[]), DbType.Binary, 32739, "VARBINARY({0})", "max length", false),
        ("BLOB", typeof(byte[]), DbType.Binary, 2147483647, "BLOB({0})", "max length", false),
        ("DATE", typeof(DateTime), DbType.Date, 10, "DATE", null, true),
        ("TIME", typeof(TimeSpan), DbType.Time, 8, "TIME", null, true),
        ("TIMESTAMP", typeof(DateTime), DbType.DateTime2, 32, "TIMESTAMP({0})", "fractional digits", true),
        ("BOOLEAN", typeof(bool), DbType.Boolean, 1, "BOOLEAN", null, true),
        ("XML", typeof(string), DbType.Xml, 2147483647, "XML", null, false),
        ("ROWID", typeof(byte[]), DbType.Binary, 40, "ROWID", null, false),
    };

    private static readonly string[] Reserved =
    {
        "ADD", "ALL", "ALLOCATE", "ALLOW", "ALTER", "AND", "ANY", "AS", "ASC", "AT", "BEGIN", "BETWEEN", "BY",
        "CALL", "CASE", "CAST", "CHECK", "CLOSE", "COLUMN", "COMMIT", "CONNECT", "CONSTRAINT", "CREATE",
        "CROSS", "CURRENT", "CURRENT_DATE", "CURRENT_SCHEMA", "CURRENT_TIME", "CURRENT_TIMESTAMP",
        "CURRENT_USER", "CURSOR", "DECLARE", "DEFAULT", "DELETE", "DESC", "DISTINCT", "DO", "DROP", "ELSE",
        "END", "ESCAPE", "EXCEPT", "EXECUTE", "EXISTS", "FETCH", "FOR", "FOREIGN", "FROM", "FULL", "FUNCTION",
        "GRANT", "GROUP", "HAVING", "IF", "IN", "INDEX", "INNER", "INSERT", "INTERSECT", "INTO", "IS", "JOIN",
        "KEY", "LEFT", "LIKE", "LIMIT", "NOT", "NULL", "OF", "OFFSET", "ON", "OPEN", "OR", "ORDER", "OUTER",
        "PRIMARY", "PROCEDURE", "REFERENCES", "RETURN", "REVOKE", "RIGHT", "ROLLBACK", "ROW", "ROWS", "SELECT",
        "SET", "SOME", "TABLE", "THEN", "TO", "UNION", "UNIQUE", "UPDATE", "USER", "USING", "VALUES", "VIEW",
        "WHEN", "WHERE", "WHILE", "WITH",
    };

    internal static DbType DbTypeFor(string sqlTypeName)
    {
        string name = sqlTypeName.Trim().ToUpperInvariant();
        if (name is "INT") name = "INTEGER";
        if (name is "DOUBLE PRECISION" or "FLOAT") name = "DOUBLE";
        if (name is "CHARACTER") name = "CHAR";
        if (name is "CHARACTER VARYING") name = "VARCHAR";
        foreach (var t in Types)
            if (t.Name == name) return t.DbType;
        return DbType.Object;
    }

    public static DataTable Get(Db2Connection connection, string collectionName, string?[]? restrictions)
    {
        ArgumentNullException.ThrowIfNull(collectionName);
        restrictions ??= Array.Empty<string?>();

        if (Eq(collectionName, DbMetaDataCollectionNames.MetaDataCollections)) return MetaDataCollections();
        if (Eq(collectionName, DbMetaDataCollectionNames.DataSourceInformation)) return DataSourceInformation(connection);
        if (Eq(collectionName, DbMetaDataCollectionNames.DataTypes)) return DataTypes();
        if (Eq(collectionName, DbMetaDataCollectionNames.Restrictions)) return RestrictionsTable();
        if (Eq(collectionName, DbMetaDataCollectionNames.ReservedWords)) return ReservedWords();

        var collection = Array.Find(Catalog, c => Eq(c.Name, collectionName))
            ?? throw new ArgumentException($"The collection '{collectionName}' is not one Db2Connection.GetSchema knows; see the MetaDataCollections collection.", nameof(collectionName));
        if (restrictions.Length > collection.Restrictions.Length)
            throw new ArgumentException($"The collection '{collection.Name}' takes at most {collection.Restrictions.Length} restrictions.", nameof(restrictions));
        if (connection.State != ConnectionState.Open)
            throw new InvalidOperationException("Connection is not open.");

        using var cmd = connection.CreateCommand();
        var sql = new System.Text.StringBuilder(collection.Select);
        bool hasWhere = collection.Select.Contains(" WHERE ", StringComparison.Ordinal);
        for (int i = 0; i < restrictions.Length; i++)
        {
            if (restrictions[i] == null) continue;
            sql.Append(hasWhere ? " AND " : " WHERE ").Append(collection.RestrictionColumns[i]).Append(" = CAST(? AS VARCHAR(258))");
            hasWhere = true;
            cmd.Parameters.Add(new Db2Parameter { Value = restrictions[i] });
        }
        sql.Append(" ORDER BY ").Append(collection.OrderBy);
        cmd.CommandText = sql.ToString();

        // Built by hand rather than with DataTable.Load, which would add the key
        // constraints the catalog views describe and that their rows do not keep.
        var table = new DataTable(collection.Name) { Locale = CultureInfo.InvariantCulture };
        using (var reader = cmd.ExecuteReader())
        {
            for (int i = 0; i < reader.FieldCount; i++)
                table.Columns.Add(reader.GetName(i), reader.GetFieldType(i));
            var values = new object[reader.FieldCount];
            while (reader.Read())
            {
                reader.GetValues(values);
                // Catalog names come back as fixed-length text in some views: trim the padding.
                for (int i = 0; i < values.Length; i++)
                    if (values[i] is string text && text.Length > 0 && text[^1] == ' ')
                        values[i] = text.TrimEnd();
                table.Rows.Add(values);
            }
        }
        table.AcceptChanges();
        return table;
    }

    private static bool Eq(string a, string b) => string.Equals(a, b, StringComparison.OrdinalIgnoreCase);

    private static DataTable MetaDataCollections()
    {
        var t = new DataTable(DbMetaDataCollectionNames.MetaDataCollections) { Locale = CultureInfo.InvariantCulture };
        t.Columns.Add(DbMetaDataColumnNames.CollectionName, typeof(string));
        t.Columns.Add(DbMetaDataColumnNames.NumberOfRestrictions, typeof(int));
        t.Columns.Add(DbMetaDataColumnNames.NumberOfIdentifierParts, typeof(int));
        t.Rows.Add(DbMetaDataCollectionNames.MetaDataCollections, 0, 0);
        t.Rows.Add(DbMetaDataCollectionNames.DataSourceInformation, 0, 0);
        t.Rows.Add(DbMetaDataCollectionNames.DataTypes, 0, 0);
        t.Rows.Add(DbMetaDataCollectionNames.Restrictions, 0, 0);
        t.Rows.Add(DbMetaDataCollectionNames.ReservedWords, 0, 0);
        foreach (var c in Catalog)
            t.Rows.Add(c.Name, c.Restrictions.Length, c.Name == "Schemas" ? 1 : 2);
        return t;
    }

    private static DataTable DataSourceInformation(Db2Connection connection)
    {
        var t = new DataTable(DbMetaDataCollectionNames.DataSourceInformation) { Locale = CultureInfo.InvariantCulture };
        t.Columns.Add(DbMetaDataColumnNames.CompositeIdentifierSeparatorPattern, typeof(string));
        t.Columns.Add(DbMetaDataColumnNames.DataSourceProductName, typeof(string));
        t.Columns.Add(DbMetaDataColumnNames.DataSourceProductVersion, typeof(string));
        t.Columns.Add(DbMetaDataColumnNames.DataSourceProductVersionNormalized, typeof(string));
        t.Columns.Add(DbMetaDataColumnNames.GroupByBehavior, typeof(GroupByBehavior));
        t.Columns.Add(DbMetaDataColumnNames.IdentifierPattern, typeof(string));
        t.Columns.Add(DbMetaDataColumnNames.IdentifierCase, typeof(IdentifierCase));
        t.Columns.Add(DbMetaDataColumnNames.OrderByColumnsInSelect, typeof(bool));
        t.Columns.Add(DbMetaDataColumnNames.ParameterMarkerFormat, typeof(string));
        t.Columns.Add(DbMetaDataColumnNames.ParameterMarkerPattern, typeof(string));
        t.Columns.Add(DbMetaDataColumnNames.ParameterNameMaxLength, typeof(int));
        t.Columns.Add(DbMetaDataColumnNames.ParameterNamePattern, typeof(string));
        t.Columns.Add(DbMetaDataColumnNames.QuotedIdentifierPattern, typeof(string));
        t.Columns.Add(DbMetaDataColumnNames.QuotedIdentifierCase, typeof(IdentifierCase));
        t.Columns.Add(DbMetaDataColumnNames.StatementSeparatorPattern, typeof(string));
        t.Columns.Add(DbMetaDataColumnNames.StringLiteralPattern, typeof(string));
        t.Columns.Add(DbMetaDataColumnNames.SupportedJoinOperators, typeof(SupportedJoinOperators));

        string version = connection.State == ConnectionState.Open ? connection.ServerVersion : "";
        t.Rows.Add(
            @"\.|/",
            "DB2 for IBM i",
            version,
            version,
            GroupByBehavior.Unrelated,
            "^[A-Za-z_#@$][A-Za-z0-9_#@$]*$",
            IdentifierCase.Insensitive,
            false,
            "?",
            @"\?|[@:][A-Za-z_][A-Za-z0-9_]*",
            128,
            "^[A-Za-z_][A-Za-z0-9_]*$",
            "\"(([^\"]|\"\")*)\"",
            IdentifierCase.Sensitive,
            ";",
            "'(([^']|'')*)'",
            SupportedJoinOperators.Inner | SupportedJoinOperators.LeftOuter | SupportedJoinOperators.RightOuter | SupportedJoinOperators.FullOuter);
        return t;
    }

    private static DataTable DataTypes()
    {
        var t = new DataTable(DbMetaDataCollectionNames.DataTypes) { Locale = CultureInfo.InvariantCulture };
        t.Columns.Add(DbMetaDataColumnNames.TypeName, typeof(string));
        t.Columns.Add(DbMetaDataColumnNames.ProviderDbType, typeof(int));
        t.Columns.Add(DbMetaDataColumnNames.ColumnSize, typeof(long));
        t.Columns.Add(DbMetaDataColumnNames.CreateFormat, typeof(string));
        t.Columns.Add(DbMetaDataColumnNames.CreateParameters, typeof(string));
        t.Columns.Add(DbMetaDataColumnNames.DataType, typeof(string));
        t.Columns.Add(DbMetaDataColumnNames.IsAutoIncrementable, typeof(bool));
        t.Columns.Add(DbMetaDataColumnNames.IsBestMatch, typeof(bool));
        t.Columns.Add(DbMetaDataColumnNames.IsCaseSensitive, typeof(bool));
        t.Columns.Add(DbMetaDataColumnNames.IsFixedLength, typeof(bool));
        t.Columns.Add(DbMetaDataColumnNames.IsFixedPrecisionScale, typeof(bool));
        t.Columns.Add(DbMetaDataColumnNames.IsLong, typeof(bool));
        t.Columns.Add(DbMetaDataColumnNames.IsNullable, typeof(bool));
        t.Columns.Add(DbMetaDataColumnNames.IsSearchable, typeof(bool));
        t.Columns.Add(DbMetaDataColumnNames.IsSearchableWithLike, typeof(bool));
        t.Columns.Add(DbMetaDataColumnNames.IsUnsigned, typeof(bool));
        t.Columns.Add(DbMetaDataColumnNames.LiteralPrefix, typeof(string));
        t.Columns.Add(DbMetaDataColumnNames.LiteralSuffix, typeof(string));
        foreach (var x in Types)
        {
            bool text = x.Type == typeof(string);
            bool isLong = x.Size >= 1073741823;
            bool best = x.Name is "SMALLINT" or "INTEGER" or "BIGINT" or "DECIMAL" or "REAL" or "DOUBLE" or "VARCHAR"
                or "VARBINARY" or "DATE" or "TIME" or "TIMESTAMP" or "BOOLEAN";
            t.Rows.Add(x.Name, (int)x.DbType, (long)x.Size, x.CreateFormat, x.Params, x.Type.FullName,
                x.Name is "SMALLINT" or "INTEGER" or "BIGINT" or "DECIMAL" or "NUMERIC", best, text, x.Fixed,
                x.Name is "DECIMAL" or "NUMERIC", isLong, true, !isLong, text && !isLong, false,
                text ? "'" : x.Type == typeof(byte[]) ? "BX'" : null, text || x.Type == typeof(byte[]) ? "'" : null);
        }
        return t;
    }

    private static DataTable RestrictionsTable()
    {
        var t = new DataTable(DbMetaDataCollectionNames.Restrictions) { Locale = CultureInfo.InvariantCulture };
        t.Columns.Add(DbMetaDataColumnNames.CollectionName, typeof(string));
        t.Columns.Add("RestrictionName", typeof(string));
        t.Columns.Add("RestrictionDefault", typeof(string));
        t.Columns.Add("RestrictionNumber", typeof(int));
        foreach (var c in Catalog)
            for (int i = 0; i < c.Restrictions.Length; i++)
                t.Rows.Add(c.Name, c.Restrictions[i], null, i + 1);
        return t;
    }

    private static DataTable ReservedWords()
    {
        var t = new DataTable(DbMetaDataCollectionNames.ReservedWords) { Locale = CultureInfo.InvariantCulture };
        t.Columns.Add(DbMetaDataColumnNames.ReservedWord, typeof(string));
        foreach (var w in Reserved) t.Rows.Add(w);
        return t;
    }
}
