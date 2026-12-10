package com.neuf.mssqllogsync.meta;

import com.neuf.mssqllogsync.config.SyncConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Loads {@link TableMeta} for the configured whitelist via system catalog views.
 *
 * <p>Only the AllocationUnitId for in-row data (au.type = 1) of the heap/clustered
 * partition (index_id IN (0,1)) is captured. v1 ignores non-aligned partitioned
 * tables (one allocation unit per table assumed).
 */
public final class MetaLoader {
    private static final Logger LOG = LoggerFactory.getLogger(MetaLoader.class);

    /** sys.columns.system_type_id values whose storage is fixed-length. */
    private static final java.util.Set<Integer> FIXED_TYPE_IDS = java.util.Set.of(
            48,   // tinyint
            52,   // smallint
            56,   // int
            127,  // bigint
            50, 104, // bit (system_type_id is 104; some catalogs report 50)
            58,   // smalldatetime
            61,   // datetime
            40,   // date
            41,   // time
            42,   // datetime2
            43,   // datetimeoffset
            59,   // real
            62,   // float
            60,   // money
            122,  // smallmoney
            36,   // uniqueidentifier
            106,  // decimal
            108,  // numeric
            175,  // char
            239,  // nchar
            173,  // binary
            189   // timestamp (rowversion): 8-byte fixed storage; unsupported value-wise
                     // but MUST occupy its fixed-area slot or all following columns shift
    );

    private static final java.util.Set<String> SUPPORTED_TYPES = java.util.Set.of(
            "bit","tinyint","smallint","int","bigint",
            "smallmoney","money","real","float",
            "smalldatetime","datetime","date","time","datetime2","datetimeoffset",
            "uniqueidentifier",
            "decimal","numeric",
            "char","nchar","binary",
            "varchar","nvarchar","varbinary","sysname"
    );

    private final SyncConfig.SourceConfig config;

    public MetaLoader(SyncConfig.SourceConfig config) {
        this.config = config;
    }

    public SchemaCache load() throws SQLException {
        SchemaCache cache = new SchemaCache();
        try (Connection conn = DriverManager.getConnection(
                config.getJdbcUrl(), config.getUsername(), config.getPassword())) {
            for (String fq : config.getTables()) {
                if (fq == null || fq.isBlank()) continue;
                if (fq.indexOf('*') >= 0) {
                    // Wildcard entry (e.g. "sales.*"): expand to every matching user table,
                    // skipping system schemas, then load each.
                    for (String[] resolved : expandWildcards(conn, fq)) {
                        TableMeta meta = loadTable(conn, resolved[0], resolved[1]);
                        if (meta != null) {
                            cache.add(meta);
                            logLoadedMeta("Loaded meta", meta);
                        }
                    }
                    continue;
                }
                String[] parts = splitTableName(fq);
                if (parts == null) {
                    LOG.warn("Skip malformed table name (must be schema.table): {}", fq);
                    continue;
                }
                TableMeta meta = loadTable(conn, parts[0], parts[1]);
                if (meta != null) {
                    cache.add(meta);
                    logLoadedMeta("Loaded meta", meta);
                }
            }
        }
        if (cache.size() == 0) {
            throw new IllegalStateException("No tables resolved from whitelist; check schema.table names and permissions.");
        }
        return cache;
    }

    /**
     * Expand a wildcard table entry ("schema.prefix*" or "schema.*") into concrete
     * (schema, table) pairs by querying sys.tables. Only user tables in non-system
     * schemas are returned; system schemas (sys/INFORMATION_SCHEMA/guest) are excluded.
     * If the entry has no dot (malformed) an empty list is returned so nothing matches.
     */
    private java.util.List<String[]> expandWildcards(Connection conn, String fq) throws SQLException {
        java.util.List<String[]> out = new java.util.ArrayList<>();
        int dot = fq.indexOf('.');
        if (dot < 0) {
            LOG.warn("Wildcard table entry must be schema.prefix*: {}", fq);
            return out;
        }
        String schema = fq.substring(0, dot);
        String pattern = fq.substring(dot + 1);          // e.g. "orders*" or "*"
        String like = pattern.replace("*", "%");
        String sql =
                "SELECT s.name, o.name FROM sys.tables o " +
                "JOIN sys.schemas s ON o.schema_id = s.schema_id " +
                "WHERE s.name = ? AND o.name LIKE ? " +
                "  AND s.name NOT IN ('sys','INFORMATION_SCHEMA','guest') " +
                "ORDER BY o.name";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, schema);
            ps.setString(2, like);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(new String[] {rs.getString(1), rs.getString(2)});
                }
            }
        }
        if (out.isEmpty()) {
            LOG.warn("Wildcard '{}' matched no user tables in schema '{}'", fq, schema);
        } else {
            LOG.info("Wildcard '{}' expanded to {} table(s)", fq, out.size());
        }
        return out;
    }

    public TableMeta loadTable(String fullName) throws SQLException {
        String[] parts = splitTableName(fullName);
        if (parts == null) {
            throw new IllegalArgumentException("Table name must be schema.table: " + fullName);
        }
        try (Connection conn = DriverManager.getConnection(
                config.getJdbcUrl(), config.getUsername(), config.getPassword())) {
            TableMeta meta = loadTable(conn, parts[0], parts[1]);
            if (meta != null) {
                logLoadedMeta("Reloaded meta", meta);
            }
            return meta;
        }
    }

    private static String[] splitTableName(String fq) {
        if (fq == null) return null;
        String[] parts = fq.split("\\.", 2);
        return parts.length == 2 ? parts : null;
    }

    private static void logLoadedMeta(String prefix, TableMeta meta) {
        LOG.info("{}: {} object_id={} alloc_unit_id={} columns={} pk={} {}",
                prefix, meta.fullName(), meta.getObjectId(), meta.getAllocationUnitId(),
                meta.getColumnCount(),
                meta.getPrimaryKeyColumns().stream().map(ColumnMeta::getName)
                        .collect(java.util.stream.Collectors.toList()),
                meta.getEnrichPlan());
    }

    private TableMeta loadTable(Connection conn, String schema, String table) throws SQLException {
        String sql =
                "SELECT TOP (1) o.object_id, p.partition_id, au.allocation_unit_id " +
                "FROM sys.tables o " +
                "JOIN sys.schemas s ON o.schema_id = s.schema_id " +
                "JOIN sys.partitions p ON p.object_id = o.object_id AND p.index_id IN (0,1) " +
                "JOIN sys.allocation_units au ON au.container_id = p.hobt_id AND au.type = 1 " +
                "WHERE s.name = ? AND o.name = ? " +
                "ORDER BY p.partition_number";
        long objectId, partitionId, allocUnitId;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, schema);
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    LOG.warn("Table not found or not heap/clustered: {}.{}", schema, table);
                    return null;
                }
                objectId = rs.getLong(1);
                partitionId = rs.getLong(2);
                allocUnitId = rs.getLong(3);
            }
        }
        List<ColumnMeta> cols = loadColumns(conn, objectId);
        if (cols.isEmpty()) {
            LOG.warn("Table {}.{} has no columns?", schema, table);
            return null;
        }
        return new TableMeta(objectId, partitionId, allocUnitId, schema, table, cols);
    }

    /** Returns the set of column_ids that participate in the table's primary key, possibly empty. */
    private java.util.Set<Integer> loadPrimaryKeyColumnIds(Connection conn, long objectId) throws SQLException {
        String sql =
                "SELECT ic.column_id " +
                "FROM sys.indexes i " +
                "JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id " +
                "WHERE i.object_id = ? AND i.is_primary_key = 1";
        java.util.Set<Integer> pkIds = new java.util.HashSet<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, objectId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) pkIds.add(rs.getInt(1));
            }
        }
        return pkIds;
    }

    private List<ColumnMeta> loadColumns(Connection conn, long objectId) throws SQLException {
        java.util.Set<Integer> pkIds = loadPrimaryKeyColumnIds(conn, objectId);
        String sql =
                "SELECT c.column_id, c.name, c.system_type_id, t.name AS type_name, " +
                "       c.max_length, c.precision, c.scale, c.is_nullable, c.is_computed, " +
                "       c.is_sparse, c.is_column_set " +
                "FROM sys.columns c " +
                "JOIN sys.types t ON c.user_type_id = t.user_type_id " +
                "WHERE c.object_id = ? " +
                "ORDER BY c.column_id";

        List<RawCol> raw = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, objectId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    RawCol r = new RawCol();
                    r.columnId = rs.getInt(1);
                    r.name = rs.getString(2);
                    r.systemTypeId = rs.getInt(3);
                    r.typeName = rs.getString(4).toLowerCase();
                    r.maxLength = rs.getInt(5);
                    r.precision = rs.getInt(6);
                    r.scale = rs.getInt(7);
                    r.nullable = rs.getBoolean(8);
                    r.computed = rs.getBoolean(9);
                    r.sparse = rs.getBoolean(10);
                    r.columnSet = rs.getBoolean(11);
                    raw.add(r);
                }
            }
        }

        // 1. Classify supported / unsupported.
        // 2. Among supported: separate fixed vs variable, by column_id ascending.
        // 3. Compute fixedOffset (cumulative) and varIndex.
        Map<Integer, String> unsupportedReasons = new HashMap<>();
        for (RawCol r : raw) {
            if (r.computed) { unsupportedReasons.put(r.columnId, "computed"); continue; }
            if (r.columnSet){ unsupportedReasons.put(r.columnId, "column_set"); continue; }
            // SPARSE columns are NOT unsupported: their values travel in the sparse vector
            // (var slot column_id 5) and are decoded by SparseColumnDecoder. They are
            // deliberately kept out of the fixed/variable slot lists because they occupy
            // neither: the vector slot already carries every present sparse value.
            if (!SUPPORTED_TYPES.contains(r.typeName)) {
                unsupportedReasons.put(r.columnId, "unsupported_type:" + r.typeName);
                continue;
            }
            if (isVarMaxOrLob(r)) {
                unsupportedReasons.put(r.columnId, "max_or_lob");
            }
        }

        // First pass: order by column_id, classify supported fixed columns and every
        // variable-area slot. Unsupported variable columns still occupy entries in the
        // row's VarOffsetArray, so they must be counted when assigning varIndex values.
        // Supported bit columns are classified separately: SQL Server packs ALL bit
        // columns of a table into ceil(n/8) shared bytes (LSB first, column_id order),
        // and the packed group sits in the fixed area at the position of the FIRST bit
        // column (verified against SQL Server 2019 row hex).
        List<RawCol> fixedOrdered = new ArrayList<>();
        List<RawCol> bitCols = new ArrayList<>();
        List<RawCol> variableSlots = new ArrayList<>();
        List<RawCol> unsupportedRemainder = new ArrayList<>();
        for (RawCol r : raw) {
            boolean unsupported = unsupportedReasons.containsKey(r.columnId);
            if (r.sparse) {
                // Handled by the sparse vector; no row slot of its own.
                continue;
            }
            if ("bit".equals(r.typeName) && !unsupported && !r.computed && !r.sparse && !r.columnSet) {
                bitCols.add(r);
            } else if (isFixedStorage(r) && !r.computed && !r.sparse && !r.columnSet) {
                // Unsupported but fixed-storage columns (e.g. timestamp/rowversion) still
                // occupy their bytes in the fixed area: keep them in fixedOrdered so the
                // offsets of every later column stay correct. Their values are emitted as
                // <skip:...> placeholders by RowDecoder/TypeCodec.
                fixedOrdered.add(r);
            } else if (!isFixedStorage(r) && !r.computed && !r.sparse && !r.columnSet) {
                variableSlots.add(r);
            } else if (unsupported) {
                unsupportedRemainder.add(r);
            }
        }
        fixedOrdered.sort(Comparator.comparingInt(o -> o.columnId));
        bitCols.sort(Comparator.comparingInt(o -> o.columnId));
        variableSlots.sort(Comparator.comparingInt(o -> o.columnId));
        unsupportedRemainder.sort(Comparator.comparingInt(o -> o.columnId));

        // Compute fixed offsets with bit packing: walk non-bit fixed columns in
        // column_id order accumulating offsets; the packed bit group claims its bytes
        // at the position of the first bit column, shifting later columns right.
        Map<Integer, Integer> fixedOffsets = new HashMap<>();
        Map<Integer, Integer> fixedLengths = new HashMap<>();
        Map<Integer, Integer> bitPositions = new HashMap<>();
        int offset = 0;
        int bitGroupStart = -1;
        for (RawCol r : fixedOrdered) {
            if (!bitCols.isEmpty() && bitGroupStart < 0 && r.columnId > bitCols.get(0).columnId) {
                bitGroupStart = offset;
                offset += (bitCols.size() + 7) / 8;
            }
            fixedOffsets.put(r.columnId, offset);
            int len = fixedStorageBytes(r);
            fixedLengths.put(r.columnId, len);
            offset += len;
        }
        if (!bitCols.isEmpty() && bitGroupStart < 0) {
            // No non-bit fixed column after the first bit column: group at the end.
            bitGroupStart = offset;
        }
        int bitBytes = (bitCols.size() + 7) / 8;
        for (int i = 0; i < bitCols.size(); i++) {
            RawCol b = bitCols.get(i);
            fixedOffsets.put(b.columnId, bitGroupStart + i / 8);
            fixedLengths.put(b.columnId, 1);
            bitPositions.put(b.columnId, i % 8);
        }

        Map<Integer, Integer> varIndex = new HashMap<>();
        for (int i = 0; i < variableSlots.size(); i++) {
            varIndex.put(variableSlots.get(i).columnId, i);
        }

        // Build ColumnMeta list ordered by physical layout: supported fixed columns
        // (bit columns merged into the packed group, ordered by fixedOffset), then every
        // variable slot (including unsupported placeholders), then other unsupported
        // columns that do not participate in simple in-row var decoding.
        List<ColumnMeta> result = new ArrayList<>(raw.size());
        List<RawCol> fixedWithBits = new ArrayList<>(fixedOrdered.size() + bitCols.size());
        fixedWithBits.addAll(fixedOrdered);
        fixedWithBits.addAll(bitCols);
        fixedWithBits.sort(Comparator.comparingInt(o -> fixedOffsets.get(o.columnId)));
        for (RawCol r : fixedWithBits) {
            boolean supported = !unsupportedReasons.containsKey(r.columnId);
            result.add(new ColumnMeta(
                    r.columnId, r.name, r.systemTypeId, r.typeName,
                    r.maxLength, r.precision, r.scale, r.nullable,
                    true, fixedOffsets.get(r.columnId), fixedLengths.get(r.columnId),
                    -1, r.columnId - 1,
                    supported, unsupportedReasons.get(r.columnId),
                    pkIds.contains(r.columnId),
                    bitPositions.getOrDefault(r.columnId, -1)));
        }
        for (RawCol r : variableSlots) {
            String reason = unsupportedReasons.get(r.columnId);
            boolean supported = reason == null;
            result.add(new ColumnMeta(
                    r.columnId, r.name, r.systemTypeId, r.typeName,
                    r.maxLength, r.precision, r.scale, r.nullable,
                    false, -1, -1,
                    varIndex.get(r.columnId), r.columnId - 1,
                    supported, reason,
                    pkIds.contains(r.columnId)));
            if (!supported) {
                LOG.warn("Column {}.{} unsupported in v1: {}", objectId, r.name, reason);
            }
        }
        for (RawCol r : raw) {
            if (!r.sparse) continue;
            boolean typeOk = SUPPORTED_TYPES.contains(r.typeName) && !isVarMaxOrLob(r);
            String reason = typeOk ? null : ("unsupported_type:" + r.typeName);
            result.add(new ColumnMeta(
                    r.columnId, r.name, r.systemTypeId, r.typeName,
                    r.maxLength, r.precision, r.scale, r.nullable,
                    false, -1, -1,
                    -1, r.columnId - 1,
                    typeOk, reason,
                    pkIds.contains(r.columnId), -1, true));
            if (!typeOk) {
                LOG.warn("Sparse column {}.{} has unsupported type {}", objectId, r.name, r.typeName);
            }
        }
        for (RawCol r : unsupportedRemainder) {
            String reason = unsupportedReasons.get(r.columnId);
            result.add(new ColumnMeta(
                    r.columnId, r.name, r.systemTypeId, r.typeName,
                    r.maxLength, r.precision, r.scale, r.nullable,
                    false, -1, -1,
                    -1, r.columnId - 1,
                    false, reason,
                    pkIds.contains(r.columnId)));
            LOG.warn("Column {}.{} unsupported in v1: {}", objectId, r.name, reason);
        }
        return Collections.unmodifiableList(result);
    }

    private static boolean isFixedStorage(RawCol r) {
        return FIXED_TYPE_IDS.contains(r.systemTypeId) && !"varchar".equals(r.typeName)
                && !"nvarchar".equals(r.typeName) && !"varbinary".equals(r.typeName)
                && !"sysname".equals(r.typeName);
    }

    private static boolean isVarMaxOrLob(RawCol r) {
        if (r.maxLength == -1) return true;
        return "text".equals(r.typeName) || "ntext".equals(r.typeName) || "image".equals(r.typeName)
                || "xml".equals(r.typeName) || "geography".equals(r.typeName)
                || "geometry".equals(r.typeName) || "hierarchyid".equals(r.typeName);
    }

    /** Storage size in bytes for a fixed-length column. */
    private static int fixedStorageBytes(RawCol r) {
        switch (r.typeName) {
            case "bit": return 1;          // v1 limitation: no packing
            case "tinyint": return 1;
            case "smallint": return 2;
            case "int": return 4;
            case "bigint": return 8;
            case "real": return 4;
            case "float": return r.maxLength; // 4 or 8
            case "smallmoney": return 4;
            case "timestamp":
                return 8; // rowversion/timestamp: fixed 8-byte slot
            case "money": return 8;
            case "smalldatetime": return 4;
            case "datetime": return 8;
            case "date": return 3;
            case "time":
            case "datetime2":
            case "datetimeoffset":
                return r.maxLength; // sys.columns.max_length already encodes scale
            case "uniqueidentifier": return 16;
            case "char":
            case "nchar":
            case "binary":
                return r.maxLength;
            case "decimal":
            case "numeric":
                return decimalBytes(r.precision);
            default:
                return r.maxLength > 0 ? r.maxLength : 0;
        }
    }

    private static int decimalBytes(int precision) {
        if (precision <= 9)  return 5;
        if (precision <= 19) return 9;
        if (precision <= 28) return 13;
        return 17;
    }

    /** Raw row from sys.columns join. */
    private static class RawCol {
        int columnId;
        String name;
        int systemTypeId;
        String typeName;
        int maxLength;
        int precision;
        int scale;
        boolean nullable;
        boolean computed;
        boolean sparse;
        boolean columnSet;
    }
}
