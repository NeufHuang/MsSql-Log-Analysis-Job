package com.neuf.mssqllogsync.tool;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Multi-table diagnostic for RowLog Contents 2 PK extraction.
 *
 * <p>Creates 7 test tables with different clustered-key types, performs controlled
 * UPDATEs, queries fn_dblog (filtered to LCX_CLUSTERED/LCX_HEAP only), and validates
 * that the PK value can be reliably extracted from Contents 2.
 *
 * <h2>Verified Layout (from empirical analysis)</h2>
 * <pre>
 * Fixed-length keys (byte[0] == 0x16):
 *   [0x16] [key_bytes LE, N bytes] [num_key_cols(1)] [0x00 0x00]
 *
 * Variable-length keys (byte[0] == 0x36):
 *   [0x36] [header 7B] [key_bytes ASCII/UTF8]
 *
 * Heap tables (LCX_HEAP):
 *   Contents 2 is NULL — no clustered key exists.
 * </pre>
 *
 * <p>Usage:
 * <pre>
 *   mvn package -q -DskipTests && java -cp target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar \
 *       com.neuf.mssqllogsync.tool.DiagnoseContents2MultiTable
 * </pre>
 */
public class DiagnoseContents2MultiTable {

    // =========================================================================
    // Reusable PK extraction — reference impl for lazy-fetch
    // =========================================================================

    /** Flag byte indicating a fixed-length clustered key in Contents 2. */
    private static final int C2_FLAG_FIXED_KEY = 0x16;
    /** Flag byte indicating a variable-length clustered key in Contents 2. */
    private static final int C2_FLAG_VAR_KEY   = 0x36;
    /** Header size (bytes) before variable-length key data starts. */
    private static final int C2_VAR_HEADER_LEN = 8; // flag(1) + 7-byte header

    /**
     * Extracts the INT primary key from Contents 2 for a single-column INT clustered PK table.
     * This is the fast-path used by the lazy-fetch mechanism for SyncOrders-like tables.
     *
     * @param contents2 the raw RowLog Contents 2 bytes (must be non-null, length >= 5)
     * @return the PK value, or null if extraction fails
     */
    public static Integer extractIntPk(byte[] contents2) {
        if (contents2 == null || contents2.length < 5) return null;
        if ((contents2[0] & 0xFF) != C2_FLAG_FIXED_KEY) return null;
        return readI32LE(contents2, 1);
    }

    /**
     * Extracts the BIGINT primary key from Contents 2.
     */
    public static Long extractBigintPk(byte[] contents2) {
        if (contents2 == null || contents2.length < 9) return null;
        if ((contents2[0] & 0xFF) != C2_FLAG_FIXED_KEY) return null;
        return readI64LE(contents2, 1);
    }

    /**
     * Extracts the SMALLINT primary key from Contents 2.
     */
    public static Short extractSmallintPk(byte[] contents2) {
        if (contents2 == null || contents2.length < 3) return null;
        if ((contents2[0] & 0xFF) != C2_FLAG_FIXED_KEY) return null;
        return (short) readU16LE(contents2, 1);
    }

    /**
     * Extracts a VARCHAR primary key from Contents 2.
     * Variable-length keys use flag 0x36 with a 7-byte header before the key data.
     */
    public static String extractVarcharPk(byte[] contents2) {
        if (contents2 == null || contents2.length <= C2_VAR_HEADER_LEN) return null;
        if ((contents2[0] & 0xFF) != C2_FLAG_VAR_KEY) return null;
        int keyLen = contents2.length - C2_VAR_HEADER_LEN;
        return new String(contents2, C2_VAR_HEADER_LEN, keyLen, StandardCharsets.ISO_8859_1);
    }

    /**
     * Extracts a UNIQUEIDENTIFIER primary key from Contents 2.
     */
    public static String extractGuidPk(byte[] contents2) {
        if (contents2 == null || contents2.length < 17) return null;
        if ((contents2[0] & 0xFF) != C2_FLAG_FIXED_KEY) return null;
        return decodeGuid(contents2, 1);
    }

    public static void main(String[] args) throws Exception {
        String host = sysOr("host", "192.168.123.11");
        int    port = Integer.parseInt(sysOr("port", "1433"));
        String user = sysOr("dbUser", "sa");
        String pwd  = sysOr("dbPassword", "Test@123456");
        String db   = sysOr("db", "MsSqlSyncTest");

        String url = String.format(
                "jdbc:sqlserver://%s:%d;databaseName=%s;user=%s;password=%s;encrypt=true;trustServerCertificate=true",
                host, port, db, user, pwd);

        try (Connection conn = DriverManager.getConnection(url)) {
            conn.setAutoCommit(true);

            // Phase 1: Create test tables
            System.out.println("╔══════════════════════════════════════════════════════════════════╗");
            System.out.println("║  Phase 1: Creating 7 test tables                                ║");
            System.out.println("╚══════════════════════════════════════════════════════════════════╝");
            createAllTables(conn);

            // Phase 2: Collect alloc_unit_ids
            Map<String, Long> allocUnits = new LinkedHashMap<>();
            String[] tables = {"DiagPkInt", "DiagPkBigint", "DiagPkSmallint",
                               "DiagPkVarchar", "DiagPkComposite", "DiagPkGuid", "DiagHeap"};
            for (String t : tables) allocUnits.put(t, getAllocUnitId(conn, t));

            // Phase 3: Drive INSERT + UPDATE
            System.out.println();
            System.out.println("╔══════════════════════════════════════════════════════════════════╗");
            System.out.println("║  Phase 2: Driving INSERT + UPDATE on each table                 ║");
            System.out.println("╚══════════════════════════════════════════════════════════════════╝");
            String startLsn = getMaxLsn(conn);

            // Expected PK values for validation
            Map<String, Object[]> expectedPks = new LinkedHashMap<>();
            String guid = "A1B2C3D4-E5F6-7890-ABCD-EF1234567890";

            exec(conn, "INSERT INTO dbo.DiagPkInt(Id,Val,Tag) VALUES(42001, 100, 'init')");
            exec(conn, "UPDATE dbo.DiagPkInt SET Val=200 WHERE Id=42001");
            expectedPks.put("DiagPkInt", new Object[]{42001});

            exec(conn, "INSERT INTO dbo.DiagPkBigint(Id,Val,Tag) VALUES(9000000000001, 100, 'init')");
            exec(conn, "UPDATE dbo.DiagPkBigint SET Val=200 WHERE Id=9000000000001");
            expectedPks.put("DiagPkBigint", new Object[]{9000000000001L});

            exec(conn, "INSERT INTO dbo.DiagPkSmallint(Id,Val,Tag) VALUES(12345, 100, 'init')");
            exec(conn, "UPDATE dbo.DiagPkSmallint SET Val=200 WHERE Id=12345");
            expectedPks.put("DiagPkSmallint", new Object[]{(short) 12345});

            exec(conn, "INSERT INTO dbo.DiagPkVarchar(Code,Val,Tag) VALUES('ORDER-XYZ-001', 100, 'init')");
            exec(conn, "UPDATE dbo.DiagPkVarchar SET Val=200 WHERE Code='ORDER-XYZ-001'");
            expectedPks.put("DiagPkVarchar", new Object[]{"ORDER-XYZ-001"});

            exec(conn, "INSERT INTO dbo.DiagPkComposite(PartA,PartB,Val,Tag) VALUES(101, 7, 100, 'init')");
            exec(conn, "UPDATE dbo.DiagPkComposite SET Val=200 WHERE PartA=101 AND PartB=7");
            expectedPks.put("DiagPkComposite", new Object[]{101, (short) 7});

            exec(conn, "INSERT INTO dbo.DiagPkGuid(Id,Val,Tag) VALUES('" + guid + "', 100, 'init')");
            exec(conn, "UPDATE dbo.DiagPkGuid SET Val=200 WHERE Id='" + guid + "'");
            expectedPks.put("DiagPkGuid", new Object[]{guid});

            exec(conn, "INSERT INTO dbo.DiagHeap(RowId,Val,Tag) VALUES(55001, 100, 'init')");
            exec(conn, "UPDATE dbo.DiagHeap SET Val=200 WHERE RowId=55001");
            expectedPks.put("DiagHeap", new Object[]{55001});

            Thread.sleep(300);
            System.out.println("  All DML complete.");

            // Phase 4: Query fn_dblog — only LCX_CLUSTERED / LCX_HEAP (skip PFS noise)
            System.out.println();
            System.out.println("╔══════════════════════════════════════════════════════════════════╗");
            System.out.println("║  Phase 3: Querying fn_dblog (LCX_CLUSTERED + LCX_HEAP only)     ║");
            System.out.println("╚══════════════════════════════════════════════════════════════════╝");

            Map<String, LogRecord> dataRecords = new LinkedHashMap<>();
            StringBuilder inClause = new StringBuilder();
            boolean first = true;
            for (Long au : allocUnits.values()) {
                if (!first) inClause.append(',');
                inClause.append(au);
                first = false;
            }

            String sql = "SELECT [Current LSN], [Operation], [Context], [AllocUnitId], " +
                    "[RowLog Contents 2], [RowLog Contents 3] " +
                    "FROM sys.fn_dblog(NULL, NULL) " +
                    "WHERE [Current LSN] > ? " +
                    "  AND [Operation] IN ('LOP_MODIFY_ROW','LOP_MODIFY_COLUMNS') " +
                    "  AND [Context] IN ('LCX_CLUSTERED','LCX_HEAP') " +
                    "  AND [AllocUnitId] IN (" + inClause + ") " +
                    "ORDER BY [Current LSN]";

            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setString(1, startLsn);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        LogRecord rec = new LogRecord();
                        rec.lsn = rs.getString(1);
                        rec.operation = rs.getString(2);
                        rec.context = rs.getString(3);
                        rec.allocUnitId = rs.getLong(4);
                        rec.contents2 = rs.getBytes(5);
                        rec.contents3 = rs.getBytes(6);
                        // Keep first data record per table
                        for (Map.Entry<String, Long> e : allocUnits.entrySet()) {
                            if (e.getValue() == rec.allocUnitId && !dataRecords.containsKey(e.getKey())) {
                                dataRecords.put(e.getKey(), rec);
                                break;
                            }
                        }
                    }
                }
            }

            for (Map.Entry<String, LogRecord> e : dataRecords.entrySet()) {
                byte[] c2 = e.getValue().contents2;
                System.out.printf("  %-18s ctx=%-14s c2=%s%n",
                        e.getKey(), e.getValue().context,
                        c2 != null ? toHex(c2) + " (" + c2.length + "B)" : "NULL");
            }

            // Phase 5: Automated Validation Matrix
            System.out.println();
            System.out.println("╔══════════════════════════════════════════════════════════════════╗");
            System.out.println("║  Phase 4: Automated Validation Matrix                           ║");
            System.out.println("╚══════════════════════════════════════════════════════════════════╝");
            System.out.println();
            System.out.printf("  %-18s %-12s %-6s %-8s %-28s %s%n",
                    "TABLE", "PK_TYPE", "C2len", "FLAG", "EXTRACTED_PK", "RESULT");
            System.out.println("  " + "─".repeat(90));

            int passed = 0, total = 0;
            String[] pkTypes = {"INT", "BIGINT", "SMALLINT", "VARCHAR", "INT+SMALLINT", "GUID", "HEAP"};

            for (int i = 0; i < tables.length; i++) {
                String t = tables[i];
                LogRecord rec = dataRecords.get(t);
                Object[] expected = expectedPks.get(t);
                total++;

                if (rec == null || rec.contents2 == null || rec.contents2.length == 0) {
                    if (t.equals("DiagHeap")) {
                        // Heap expected to have no Contents2
                        System.out.printf("  %-18s %-12s %-6s %-8s %-28s %s%n",
                                t, pkTypes[i], "0", "N/A", "(heap: no clustered key)", "✓ EXPECTED");
                        passed++;
                    } else {
                        System.out.printf("  %-18s %-12s %-6s %-8s %-28s %s%n",
                                t, pkTypes[i], "0", "??", "(no data)", "✗ FAIL");
                    }
                    continue;
                }

                byte[] c2 = rec.contents2;
                int flag = c2[0] & 0xFF;
                String extracted;
                boolean match;

                switch (t) {
                    case "DiagPkInt": {
                        Integer pk = extractIntPk(c2);
                        extracted = String.valueOf(pk);
                        match = pk != null && pk == ((Number) expected[0]).intValue();
                        break;
                    }
                    case "DiagPkBigint": {
                        Long pk = extractBigintPk(c2);
                        extracted = String.valueOf(pk);
                        match = pk != null && pk == ((Number) expected[0]).longValue();
                        break;
                    }
                    case "DiagPkSmallint": {
                        Short pk = extractSmallintPk(c2);
                        extracted = String.valueOf(pk);
                        match = pk != null && pk == ((Number) expected[0]).shortValue();
                        break;
                    }
                    case "DiagPkVarchar": {
                        String pk = extractVarcharPk(c2);
                        extracted = "\"" + pk + "\"";
                        match = pk != null && pk.equals(expected[0]);
                        break;
                    }
                    case "DiagPkComposite": {
                        // Composite: INT(4) + SMALLINT(2) starting at byte[1]
                        int partA = readI32LE(c2, 1);
                        short partB = (short) readU16LE(c2, 5);
                        extracted = "(" + partA + ", " + partB + ")";
                        match = partA == ((Number) expected[0]).intValue()
                                && partB == ((Number) expected[1]).shortValue();
                        break;
                    }
                    case "DiagPkGuid": {
                        String pk = extractGuidPk(c2);
                        extracted = pk;
                        match = pk != null && pk.equalsIgnoreCase((String) expected[0]);
                        break;
                    }
                    default:
                        extracted = "??";
                        match = false;
                }

                if (match) passed++;
                System.out.printf("  %-18s %-12s %-6d 0x%02X    %-28s %s%n",
                        t, pkTypes[i], c2.length, flag, extracted,
                        match ? "✓ PASS" : "✗ FAIL");
            }

            // Final summary
            System.out.println("  " + "─".repeat(90));
            System.out.printf("  TOTAL: %d/%d passed%n", passed, total);

            System.out.println();
            System.out.println("╔══════════════════════════════════════════════════════════════════╗");
            System.out.println("║  CONCLUSION                                                     ║");
            System.out.println("╚══════════════════════════════════════════════════════════════════╝");
            System.out.println();
            if (passed == total) {
                System.out.println("  ✓ ALL TESTS PASSED");
                System.out.println();
                System.out.println("  Contents 2 structure (confirmed for all clustered-key types):");
                System.out.println("    Fixed keys (flag=0x16): [0x16][key_bytes LE][num_cols(1)][00][00]");
                System.out.println("    Var keys   (flag=0x36): [0x36][7B header][key_bytes]");
                System.out.println("    Heap       (LCX_HEAP):  Contents 2 = NULL (no clustered key)");
                System.out.println();
                System.out.println("  → For SyncOrders (INT PK): extractIntPk(contents2) = readI32LE(c2, 1)");
                System.out.println("  → RID→PK mapping NOT needed for any clustered table.");
            } else {
                System.out.println("  ✗ " + (total - passed) + " test(s) failed. Investigate above.");
            }
        }
    }

    // =========================================================================
    // Table Creation
    // =========================================================================

    private static void createAllTables(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("IF OBJECT_ID('dbo.DiagPkInt','U') IS NOT NULL DROP TABLE dbo.DiagPkInt;\n" +
                    "CREATE TABLE dbo.DiagPkInt (Id INT NOT NULL PRIMARY KEY, Val INT NOT NULL, Tag VARCHAR(32) NOT NULL);\n" +
                    "ALTER TABLE dbo.DiagPkInt REBUILD WITH (DATA_COMPRESSION = NONE);");
            System.out.println("  [✓] DiagPkInt (INT PK)");

            st.execute("IF OBJECT_ID('dbo.DiagPkBigint','U') IS NOT NULL DROP TABLE dbo.DiagPkBigint;\n" +
                    "CREATE TABLE dbo.DiagPkBigint (Id BIGINT NOT NULL PRIMARY KEY, Val INT NOT NULL, Tag VARCHAR(32) NOT NULL);\n" +
                    "ALTER TABLE dbo.DiagPkBigint REBUILD WITH (DATA_COMPRESSION = NONE);");
            System.out.println("  [✓] DiagPkBigint (BIGINT PK)");

            st.execute("IF OBJECT_ID('dbo.DiagPkSmallint','U') IS NOT NULL DROP TABLE dbo.DiagPkSmallint;\n" +
                    "CREATE TABLE dbo.DiagPkSmallint (Id SMALLINT NOT NULL PRIMARY KEY, Val INT NOT NULL, Tag VARCHAR(32) NOT NULL);\n" +
                    "ALTER TABLE dbo.DiagPkSmallint REBUILD WITH (DATA_COMPRESSION = NONE);");
            System.out.println("  [✓] DiagPkSmallint (SMALLINT PK)");

            st.execute("IF OBJECT_ID('dbo.DiagPkVarchar','U') IS NOT NULL DROP TABLE dbo.DiagPkVarchar;\n" +
                    "CREATE TABLE dbo.DiagPkVarchar (Code VARCHAR(32) NOT NULL PRIMARY KEY CLUSTERED, Val INT NOT NULL, Tag VARCHAR(32) NOT NULL);\n" +
                    "ALTER TABLE dbo.DiagPkVarchar REBUILD WITH (DATA_COMPRESSION = NONE);");
            System.out.println("  [✓] DiagPkVarchar (VARCHAR(32) clustered PK)");

            st.execute("IF OBJECT_ID('dbo.DiagPkComposite','U') IS NOT NULL DROP TABLE dbo.DiagPkComposite;\n" +
                    "CREATE TABLE dbo.DiagPkComposite (PartA INT NOT NULL, PartB SMALLINT NOT NULL, Val INT NOT NULL, Tag VARCHAR(32) NOT NULL, PRIMARY KEY CLUSTERED (PartA, PartB));\n" +
                    "ALTER TABLE dbo.DiagPkComposite REBUILD WITH (DATA_COMPRESSION = NONE);");
            System.out.println("  [✓] DiagPkComposite (INT+SMALLINT composite PK)");

            st.execute("IF OBJECT_ID('dbo.DiagPkGuid','U') IS NOT NULL DROP TABLE dbo.DiagPkGuid;\n" +
                    "CREATE TABLE dbo.DiagPkGuid (Id UNIQUEIDENTIFIER NOT NULL PRIMARY KEY CLUSTERED, Val INT NOT NULL, Tag VARCHAR(32) NOT NULL);\n" +
                    "ALTER TABLE dbo.DiagPkGuid REBUILD WITH (DATA_COMPRESSION = NONE);");
            System.out.println("  [✓] DiagPkGuid (UNIQUEIDENTIFIER PK)");

            st.execute("IF OBJECT_ID('dbo.DiagHeap','U') IS NOT NULL DROP TABLE dbo.DiagHeap;\n" +
                    "CREATE TABLE dbo.DiagHeap (RowId INT NOT NULL, Val INT NOT NULL, Tag VARCHAR(32) NOT NULL);\n" +
                    "ALTER TABLE dbo.DiagHeap REBUILD WITH (DATA_COMPRESSION = NONE);");
            System.out.println("  [✓] DiagHeap (no clustered index, heap)");
        }
    }

    // =========================================================================
    // Metadata & SQL helpers
    // =========================================================================

    private static long getAllocUnitId(Connection conn, String tableName) throws SQLException {
        String sql = "SELECT TOP 1 au.allocation_unit_id " +
                "FROM sys.allocation_units au " +
                "JOIN sys.partitions p ON au.container_id = p.hobt_id " +
                "JOIN sys.objects o ON p.object_id = o.object_id " +
                "WHERE o.name = ? AND au.type = 1";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) return rs.getLong(1);
            }
        }
        throw new SQLException("Cannot find alloc_unit_id for table: " + tableName);
    }

    private static String getMaxLsn(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT MAX([Current LSN]) FROM sys.fn_dblog(NULL, NULL)")) {
            if (rs.next()) { String s = rs.getString(1); if (s != null) return s; }
        }
        return "00000000:00000000:0000";
    }

    private static void exec(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement()) { st.execute(sql); }
    }

    // =========================================================================
    // Binary decode utilities
    // =========================================================================

    private static String decodeGuid(byte[] buf, int off) {
        long d1 = ((long) readI32LE(buf, off)) & 0xFFFFFFFFL;
        int  d2 = readU16LE(buf, off + 4);
        int  d3 = readU16LE(buf, off + 6);
        return String.format("%08x-%04x-%04x-%02x%02x-%02x%02x%02x%02x%02x%02x",
                d1, d2, d3,
                buf[off+8]&0xFF, buf[off+9]&0xFF, buf[off+10]&0xFF, buf[off+11]&0xFF,
                buf[off+12]&0xFF, buf[off+13]&0xFF, buf[off+14]&0xFF, buf[off+15]&0xFF);
    }

    private static String toHex(byte[] b) {
        StringBuilder sb = new StringBuilder(b.length * 2);
        for (byte v : b) sb.append(String.format("%02X", v & 0xFF));
        return sb.toString();
    }

    private static int readU16LE(byte[] b, int off) {
        return (b[off] & 0xFF) | ((b[off + 1] & 0xFF) << 8);
    }

    private static int readI32LE(byte[] b, int off) {
        return (b[off]&0xFF) | ((b[off+1]&0xFF)<<8) | ((b[off+2]&0xFF)<<16) | ((b[off+3]&0xFF)<<24);
    }

    private static long readI64LE(byte[] b, int off) {
        return ((long)(b[off]&0xFF)) | (((long)(b[off+1]&0xFF))<<8)
                | (((long)(b[off+2]&0xFF))<<16) | (((long)(b[off+3]&0xFF))<<24)
                | (((long)(b[off+4]&0xFF))<<32) | (((long)(b[off+5]&0xFF))<<40)
                | (((long)(b[off+6]&0xFF))<<48) | (((long)(b[off+7]&0xFF))<<56);
    }

    private static long readU32LE(byte[] b, int off) {
        return ((long)(b[off]&0xFF)) | (((long)(b[off+1]&0xFF))<<8)
                | (((long)(b[off+2]&0xFF))<<16) | (((long)(b[off+3]&0xFF))<<24);
    }

    private static String sysOr(String key, String def) {
        String v = System.getProperty(key);
        if (v == null || v.isBlank()) v = System.getenv(key.toUpperCase());
        return (v == null || v.isBlank()) ? def : v;
    }

    // =========================================================================
    // Data types
    // =========================================================================

    private static class LogRecord {
        String lsn, operation, context, txId;
        long allocUnitId;
        byte[] contents2, contents3;
        int offsetInRow, c2Len, c3Len;
    }
}
