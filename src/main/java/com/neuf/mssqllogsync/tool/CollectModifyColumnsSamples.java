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

            // ------- I/J/K/L/M: pure fixed-only updates to reverse-engineer LOP_MODIFY_COLUMNS -------
            // I: Amount only, value-magnitude change (decimal precision boundary)
            seedRow(conn, baseId + 8, "S-I", "III-init", new BigDecimal("1.0000"), true);
            updateAmountOnly(conn, baseId + 8, new BigDecimal("99999999.9999"));
            // J: CreatedAt only
            seedRow(conn, baseId + 9, "S-J", "JJJ-init", new BigDecimal("10.0000"), true);
            updateCreatedAtOnly(conn, baseId + 9, LocalDateTime.now().plusDays(7).withNano(0));
            // K: IsActive only (already covered as bit-flip in RunChanges, repeated here for symmetry)
            seedRow(conn, baseId + 10, "S-K", "KKK-init", new BigDecimal("10.0000"), true);
            updateIsActiveOnly(conn, baseId + 10, false);
            // L: Amount + CreatedAt (two fixed, both multi-byte)
            seedRow(conn, baseId + 11, "S-L", "LLL-init", new BigDecimal("10.0000"), true);
            updateAmountAndCreatedAt(conn, baseId + 11, new BigDecimal("42.4242"), LocalDateTime.now().plusDays(3).withNano(0));
            // M: CreatedAt + IsActive (multi-byte fixed + 1-byte fixed)
            seedRow(conn, baseId + 12, "S-M", "MMM-init", new BigDecimal("10.0000"), true);
            updateCreatedAtAndIsActive(conn, baseId + 12, LocalDateTime.now().plusDays(5).withNano(0), false);
            // N: same as C (Amount+IsActive) but different values to confirm scenario C is reproducible
            seedRow(conn, baseId + 13, "S-N", "NNN-init", new BigDecimal("10.0000"), true);
            updateAmountAndIsActive(conn, baseId + 13, new BigDecimal("77.7777"), false);

            System.out.println("[samples] done. base=" + baseId + " (used ids "
                    + baseId + ".." + (baseId + 13) + ")");
        }
    }

    private static void updateAmountOnly(Connection c, int id, BigDecimal amt) throws SQLException, InterruptedException {
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE dbo.SyncOrders SET Amount = ? WHERE Id = ?")) {
            ps.setBigDecimal(1, amt); ps.setInt(2, id); ps.executeUpdate();
        }
        System.out.println("[scn] I  id=" + id + " UPDATE Amount only (single fixed multi-byte)");
        Thread.sleep(500);
    }

    private static void updateCreatedAtOnly(Connection c, int id, LocalDateTime ts) throws SQLException, InterruptedException {
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE dbo.SyncOrders SET CreatedAt = ? WHERE Id = ?")) {
            ps.setTimestamp(1, Timestamp.valueOf(ts)); ps.setInt(2, id); ps.executeUpdate();
        }
        System.out.println("[scn] J  id=" + id + " UPDATE CreatedAt only (single fixed)");
        Thread.sleep(500);
    }

    private static void updateIsActiveOnly(Connection c, int id, boolean flag) throws SQLException, InterruptedException {
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE dbo.SyncOrders SET IsActive = ? WHERE Id = ?")) {
            ps.setBoolean(1, flag); ps.setInt(2, id); ps.executeUpdate();
        }
        System.out.println("[scn] K  id=" + id + " UPDATE IsActive only (bit)");
        Thread.sleep(500);
    }

    private static void updateAmountAndCreatedAt(Connection c, int id, BigDecimal amt, LocalDateTime ts) throws SQLException, InterruptedException {
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE dbo.SyncOrders SET Amount = ?, CreatedAt = ? WHERE Id = ?")) {
            ps.setBigDecimal(1, amt); ps.setTimestamp(2, Timestamp.valueOf(ts)); ps.setInt(3, id); ps.executeUpdate();
        }
        System.out.println("[scn] L  id=" + id + " UPDATE Amount+CreatedAt (two multi-byte fixed)");
        Thread.sleep(500);
    }

    private static void updateCreatedAtAndIsActive(Connection c, int id, LocalDateTime ts, boolean flag) throws SQLException, InterruptedException {
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE dbo.SyncOrders SET CreatedAt = ?, IsActive = ? WHERE Id = ?")) {
            ps.setTimestamp(1, Timestamp.valueOf(ts)); ps.setBoolean(2, flag); ps.setInt(3, id); ps.executeUpdate();
        }
        System.out.println("[scn] M  id=" + id + " UPDATE CreatedAt+IsActive (multi-byte + 1-byte fixed)");
        Thread.sleep(500);
    }

    private static void updateAmountAndIsActive(Connection c, int id, BigDecimal amt, boolean flag) throws SQLException, InterruptedException {
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE dbo.SyncOrders SET Amount = ?, IsActive = ? WHERE Id = ?")) {
            ps.setBigDecimal(1, amt); ps.setBoolean(2, flag); ps.setInt(3, id); ps.executeUpdate();
        }
        System.out.println("[scn] N  id=" + id + " UPDATE Amount+IsActive (repeat of C with different values)");
        Thread.sleep(500);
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
