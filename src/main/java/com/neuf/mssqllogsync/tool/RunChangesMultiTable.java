package com.neuf.mssqllogsync.tool;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDateTime;

/**
 * Drives a small mixed INSERT/UPDATE/DELETE workload against TWO tables so the running Flink
 * job can demonstrate keyBy(schema.table) + multi-parallel EnrichOperator / Sink behaviour.
 *
 * <p>Tables used:
 * <ul>
 *   <li>{@code dbo.SyncOrders} — primary test table (INT PK)</li>
 *   <li>{@code dbo.SyncCustomers} — auxiliary test table created on demand (INT PK)</li>
 * </ul>
 *
 * <p>Run via: {@code java -cp target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar
 * com.neuf.mssqllogsync.tool.RunChangesMultiTable -DbaseId=20000}
 */
public class RunChangesMultiTable {

    public static void main(String[] args) throws SQLException, InterruptedException {
        String host = sysOr("host", "192.168.123.11");
        int    port = Integer.parseInt(sysOr("port", "1433"));
        String user = sysOr("dbUser", "sa");
        String pwd  = sysOr("dbPassword", "Test@123456");
        String db   = sysOr("db", "MsSqlSyncTest");
        int baseId  = Integer.parseInt(sysOr("baseId", "20000"));
        boolean skipDelete = Boolean.parseBoolean(sysOr("skipDelete", "false"));

        String url = String.format(
                "jdbc:sqlserver://%s:%d;databaseName=%s;user=%s;password=%s;encrypt=true;trustServerCertificate=true",
                host, port, db, user, pwd);

        try (Connection conn = DriverManager.getConnection(url)) {
            conn.setAutoCommit(true);
            ensureCustomersTable(conn);
            runOrdersChanges(conn, baseId, skipDelete);
            runCustomersChanges(conn, baseId, skipDelete);
        }

        System.out.println("[multi-changes] done.");
    }

    private static void ensureCustomersTable(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT COUNT(*) FROM sys.tables WHERE name = 'SyncCustomers' AND schema_id = SCHEMA_ID('dbo')")) {
            rs.next();
            if (rs.getInt(1) > 0) return;
        }
        try (Statement st = conn.createStatement()) {
            st.execute(
                    "CREATE TABLE dbo.SyncCustomers (" +
                    "  Id INT NOT NULL PRIMARY KEY," +
                    "  Name NVARCHAR(64) NOT NULL," +
                    "  Score INT NOT NULL," +
                    "  CreatedAt DATETIME2 NOT NULL" +
                    ")");
            // Disable row/page compression so log layout matches our decoder assumptions.
            st.execute("ALTER TABLE dbo.SyncCustomers REBUILD WITH (DATA_COMPRESSION = NONE)");
            System.out.println("[multi-changes] created dbo.SyncCustomers");
        }
    }

    private static void runOrdersChanges(Connection conn, int baseId, boolean skipDelete) throws SQLException, InterruptedException {
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO dbo.SyncOrders(Id, Code, Title, Amount, CreatedAt, IsActive) " +
                "VALUES (?, ?, ?, ?, ?, ?)")) {
            ps.setInt(1, baseId);
            ps.setString(2, "MT-" + baseId);
            ps.setString(3, "Multi-Order-" + baseId);
            ps.setBigDecimal(4, new BigDecimal("10.0000"));
            ps.setTimestamp(5, Timestamp.valueOf(LocalDateTime.now().withNano(0)));
            ps.setBoolean(6, true);
            ps.executeUpdate();
        }
        System.out.println("[multi-changes] orders.INSERT id=" + baseId);
        Thread.sleep(300);

        try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE dbo.SyncOrders SET Amount = ? WHERE Id = ?")) {
            ps.setBigDecimal(1, new BigDecimal("20.0000"));
            ps.setInt(2, baseId);
            ps.executeUpdate();
        }
        System.out.println("[multi-changes] orders.UPDATE id=" + baseId + " Amount->20");
        if (skipDelete) {
            System.out.println("[multi-changes] orders.DELETE skipped (skipDelete=true)");
            return;
        }
        Thread.sleep(300);

        try (PreparedStatement ps = conn.prepareStatement(
                "DELETE FROM dbo.SyncOrders WHERE Id = ?")) {
            ps.setInt(1, baseId);
            ps.executeUpdate();
        }
        System.out.println("[multi-changes] orders.DELETE id=" + baseId);
    }

    private static void runCustomersChanges(Connection conn, int baseId, boolean skipDelete) throws SQLException, InterruptedException {
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO dbo.SyncCustomers(Id, Name, Score, CreatedAt) VALUES (?, ?, ?, ?)")) {
            ps.setInt(1, baseId);
            ps.setString(2, "Alice-" + baseId);
            ps.setInt(3, 100);
            ps.setTimestamp(4, Timestamp.valueOf(LocalDateTime.now().withNano(0)));
            ps.executeUpdate();
        }
        System.out.println("[multi-changes] customers.INSERT id=" + baseId);
        Thread.sleep(300);

        try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE dbo.SyncCustomers SET Score = ? WHERE Id = ?")) {
            ps.setInt(1, 250);
            ps.setInt(2, baseId);
            ps.executeUpdate();
        }
        System.out.println("[multi-changes] customers.UPDATE id=" + baseId + " Score->250");
        if (skipDelete) {
            System.out.println("[multi-changes] customers.DELETE skipped (skipDelete=true)");
            return;
        }
        Thread.sleep(300);

        try (PreparedStatement ps = conn.prepareStatement(
                "DELETE FROM dbo.SyncCustomers WHERE Id = ?")) {
            ps.setInt(1, baseId);
            ps.executeUpdate();
        }
        System.out.println("[multi-changes] customers.DELETE id=" + baseId);
    }

    private static String sysOr(String key, String def) {
        String v = System.getProperty(key);
        if (v == null || v.isBlank()) v = System.getenv(key.toUpperCase());
        return (v == null || v.isBlank()) ? def : v;
    }
}
