package com.neuf.mssqllogsync.tool;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.LocalDateTime;

/**
 * Drives a controlled matrix of UPDATE statements against dbo.SyncOrders so the
 * running Flink job (or a direct fn_dblog dump) can capture multiple
 * LOP_MODIFY_COLUMNS samples to reverse-engineer the on-disk layout.
 *
 * <p>Each scenario seeds a fresh row with a known baseline, runs ONE UPDATE,
 * then a brief sleep so the resulting LSN-ordered log lines remain readable.
 *
 * <p>Usage:
 * <pre>
 *   java -DbaseId=7001 -cp mssql-log-analysis-job.jar \
 *        com.neuf.mssqllogsync.tool.CollectModifyColumnsSamples
 * </pre>
 *
 * <p>Run AFTER starting the Flink job; tail v2-job.log to inspect the samples.
 */
public class CollectModifyColumnsSamples {

    public static void main(String[] args) throws SQLException, InterruptedException {
        String host = sysOr("host", "192.168.123.11");
        int    port = Integer.parseInt(sysOr("port", "1433"));
        String user = sysOr("dbUser", "sa");
        String pwd  = sysOr("dbPassword", "Test@123456");
        String db   = sysOr("db", "MsSqlSyncTest");
        int baseId  = Integer.parseInt(sysOr("baseId", "7001"));

        String url = String.format(
                "jdbc:sqlserver://%s:%d;databaseName=%s;user=%s;password=%s;encrypt=true;trustServerCertificate=true",
                host, port, db, user, pwd);

        try (Connection conn = DriverManager.getConnection(url)) {
            conn.setAutoCommit(true);

            // ------- Scenario A: two variable-length columns -------
            seedRow(conn, baseId + 0, "S-A", "AAA-init", new BigDecimal("10.0000"), true);
            updateTwoVarcol(conn, baseId + 0, "S-A-new-code-longer", "AAA-new-title-longer");

            // ------- Scenario B: one fixed + one variable -------
            seedRow(conn, baseId + 1, "S-B", "BBB-init", new BigDecimal("20.0000"), true);
            updateFixedAndVar(conn, baseId + 1, new BigDecimal("21.1100"), "BBB-new-title");

            // ------- Scenario C: two fixed-length columns -------
            seedRow(conn, baseId + 2, "S-C", "CCC-init", new BigDecimal("30.0000"), true);
            updateTwoFixed(conn, baseId + 2, new BigDecimal("31.1100"), false);

            // ------- Scenario D: three columns (fixed + fixed + var) -------
            seedRow(conn, baseId + 3, "S-D", "DDD-init", new BigDecimal("40.0000"), true);
            updateThree(conn, baseId + 3, new BigDecimal("41.1100"), false, "DDD-new-title");

            // ------- Scenario E: single variable-length column (Title only) -------
            seedRow(conn, baseId + 4, "S-E", "EEE-init", new BigDecimal("50.0000"), true);
            updateSingleVar(conn, baseId + 4, "EEE-only-title-changed");

            // ------- Scenario F: var column -> NULL -------
            seedRow(conn, baseId + 5, "S-F", "FFF-init", new BigDecimal("60.0000"), true);
            updateTitleToNull(conn, baseId + 5);

            // ------- Scenario G: var column from NULL -> value -------
            seedRowNullTitle(conn, baseId + 6, "S-G", new BigDecimal("70.0000"), true);
            updateSingleVar(conn, baseId + 6, "GGG-set-from-null");

            // ------- Scenario H: shrink a variable-length column -------
            seedRow(conn, baseId + 7, "S-H", "HHH-init-long-title-string", new BigDecimal("80.0000"), true);
            updateSingleVar(conn, baseId + 7, "short");

            System.out.println("[samples] done. base=" + baseId + " (used ids "
                    + baseId + ".." + (baseId + 7) + ")");
        }
    }

    // ------------------- helpers -------------------

    private static void seedRow(Connection c, int id, String code, String title,
                                BigDecimal amt, boolean active) throws SQLException, InterruptedException {
        try (PreparedStatement ps = c.prepareStatement(
                "INSERT INTO dbo.SyncOrders(Id, Code, Title, Amount, CreatedAt, IsActive) " +
                "VALUES (?, ?, ?, ?, ?, ?)")) {
            ps.setInt(1, id);
            ps.setString(2, code);
            ps.setString(3, title);
            ps.setBigDecimal(4, amt);
            ps.setTimestamp(5, Timestamp.valueOf(LocalDateTime.now().withNano(0)));
            ps.setBoolean(6, active);
            ps.executeUpdate();
        }
        System.out.println("[seed] id=" + id + " code=" + code + " title=" + title + " amt=" + amt + " active=" + active);
        Thread.sleep(300);
    }

    private static void seedRowNullTitle(Connection c, int id, String code,
                                         BigDecimal amt, boolean active) throws SQLException, InterruptedException {
        try (PreparedStatement ps = c.prepareStatement(
                "INSERT INTO dbo.SyncOrders(Id, Code, Title, Amount, CreatedAt, IsActive) " +
                "VALUES (?, ?, NULL, ?, ?, ?)")) {
            ps.setInt(1, id);
            ps.setString(2, code);
            ps.setBigDecimal(3, amt);
            ps.setTimestamp(4, Timestamp.valueOf(LocalDateTime.now().withNano(0)));
            ps.setBoolean(5, active);
            ps.executeUpdate();
        }
        System.out.println("[seed] id=" + id + " code=" + code + " title=NULL amt=" + amt + " active=" + active);
        Thread.sleep(300);
    }

    private static void updateTwoVarcol(Connection c, int id, String newCode, String newTitle) throws SQLException, InterruptedException {
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE dbo.SyncOrders SET Code = ?, Title = ? WHERE Id = ?")) {
            ps.setString(1, newCode);
            ps.setString(2, newTitle);
            ps.setInt(3, id);
            ps.executeUpdate();
        }
        System.out.println("[scn] A  id=" + id + " UPDATE Code+Title (two var)");
        Thread.sleep(500);
    }

    private static void updateFixedAndVar(Connection c, int id, BigDecimal amt, String newTitle) throws SQLException, InterruptedException {
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE dbo.SyncOrders SET Amount = ?, Title = ? WHERE Id = ?")) {
            ps.setBigDecimal(1, amt);
            ps.setString(2, newTitle);
            ps.setInt(3, id);
            ps.executeUpdate();
        }
        System.out.println("[scn] B  id=" + id + " UPDATE Amount+Title (fixed+var)");
        Thread.sleep(500);
    }

    private static void updateTwoFixed(Connection c, int id, BigDecimal amt, boolean active) throws SQLException, InterruptedException {
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE dbo.SyncOrders SET Amount = ?, IsActive = ? WHERE Id = ?")) {
            ps.setBigDecimal(1, amt);
            ps.setBoolean(2, active);
            ps.setInt(3, id);
            ps.executeUpdate();
        }
        System.out.println("[scn] C  id=" + id + " UPDATE Amount+IsActive (two fixed)");
        Thread.sleep(500);
    }

    private static void updateThree(Connection c, int id, BigDecimal amt, boolean active, String newTitle) throws SQLException, InterruptedException {
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE dbo.SyncOrders SET Amount = ?, IsActive = ?, Title = ? WHERE Id = ?")) {
            ps.setBigDecimal(1, amt);
            ps.setBoolean(2, active);
            ps.setString(3, newTitle);
            ps.setInt(4, id);
            ps.executeUpdate();
        }
        System.out.println("[scn] D  id=" + id + " UPDATE Amount+IsActive+Title");
        Thread.sleep(500);
    }

    private static void updateSingleVar(Connection c, int id, String newTitle) throws SQLException, InterruptedException {
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE dbo.SyncOrders SET Title = ? WHERE Id = ?")) {
            ps.setString(1, newTitle);
            ps.setInt(2, id);
            ps.executeUpdate();
        }
        System.out.println("[scn] E/G/H id=" + id + " UPDATE Title only (single var)");
        Thread.sleep(500);
    }

    private static void updateTitleToNull(Connection c, int id) throws SQLException, InterruptedException {
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE dbo.SyncOrders SET Title = NULL WHERE Id = ?")) {
            ps.setInt(1, id);
            ps.executeUpdate();
        }
        System.out.println("[scn] F  id=" + id + " UPDATE Title -> NULL");
        Thread.sleep(500);
    }

    private static String sysOr(String key, String def) {
        String v = System.getProperty(key);
        if (v == null || v.isBlank()) v = System.getenv(key.toUpperCase());
        return (v == null || v.isBlank()) ? def : v;
    }
}
