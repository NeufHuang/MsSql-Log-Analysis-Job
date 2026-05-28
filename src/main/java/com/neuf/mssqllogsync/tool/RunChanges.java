package com.neuf.mssqllogsync.tool;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.LocalDateTime;

/**
 * Drives a few INSERT/UPDATE/DELETE rows against dbo.SyncOrders so the running
 * Flink job can pick them up via fn_dblog.
 *
 * <p>Run via: {@code mvn exec:java -Dexec.mainClass=com.neuf.mssqllogsync.tool.RunChanges}
 */
public class RunChanges {

    public static void main(String[] args) throws SQLException, InterruptedException {
        String host = sysOr("host", "192.168.123.11");
        int    port = Integer.parseInt(sysOr("port", "1433"));
        String user = sysOr("dbUser", "sa");
        String pwd  = sysOr("dbPassword", "Test@123456");
        String db   = sysOr("db", "MsSqlSyncTest");
        int baseId  = Integer.parseInt(sysOr("baseId", "1001"));

        String url = String.format(
                "jdbc:sqlserver://%s:%d;databaseName=%s;user=%s;password=%s;encrypt=true;trustServerCertificate=true",
                host, port, db, user, pwd);

        try (Connection conn = DriverManager.getConnection(url)) {
            conn.setAutoCommit(true);

            // 1) INSERT
            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT INTO dbo.SyncOrders(Id, Code, Title, Amount, CreatedAt, IsActive) " +
                    "VALUES (?, ?, ?, ?, ?, ?)")) {
                ps.setInt(1, baseId);
                ps.setString(2, "A-" + baseId);
                ps.setString(3, "订单标题-" + baseId);
                ps.setBigDecimal(4, new BigDecimal("12.3400"));
                ps.setTimestamp(5, Timestamp.valueOf(LocalDateTime.now().withNano(0)));
                ps.setBoolean(6, true);
                ps.executeUpdate();
            }
            System.out.println("[changes] INSERT id=" + baseId);
            Thread.sleep(500);

            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT INTO dbo.SyncOrders(Id, Code, Title, Amount, CreatedAt, IsActive) " +
                    "VALUES (?, ?, ?, ?, ?, ?)")) {
                ps.setInt(1, baseId + 1);
                ps.setString(2, "B-" + (baseId + 1));
                ps.setNull(3, java.sql.Types.NVARCHAR); // NULL Title
                ps.setBigDecimal(4, new BigDecimal("-99.9999"));
                ps.setTimestamp(5, Timestamp.valueOf(LocalDateTime.now().withNano(0)));
                ps.setNull(6, java.sql.Types.BIT);     // NULL IsActive
                ps.executeUpdate();
            }
            System.out.println("[changes] INSERT id=" + (baseId + 1) + " (Title/IsActive=NULL)");
            Thread.sleep(500);

            // 2a) UPDATE - single fixed-length column (Amount only)
            //     => emits LOP_MODIFY_ROW; v2 should decode it into changedColumns.
            try (PreparedStatement ps = conn.prepareStatement(
                    "UPDATE dbo.SyncOrders SET Amount = ? WHERE Id = ?")) {
                ps.setBigDecimal(1, new BigDecimal("55.5500"));
                ps.setInt(2, baseId);
                ps.executeUpdate();
            }
            System.out.println("[changes] UPDATE id=" + baseId + " set Amount only (single fixed col)");
            Thread.sleep(500);

            // 2b) UPDATE - single fixed-length column (IsActive bit only)
            try (PreparedStatement ps = conn.prepareStatement(
                    "UPDATE dbo.SyncOrders SET IsActive = ? WHERE Id = ?")) {
                ps.setBoolean(1, false);
                ps.setInt(2, baseId);
                ps.executeUpdate();
            }
            System.out.println("[changes] UPDATE id=" + baseId + " set IsActive only (single bit col)");
            Thread.sleep(500);

            // 2c) UPDATE - single fixed-length column (CreatedAt datetime only)
            try (PreparedStatement ps = conn.prepareStatement(
                    "UPDATE dbo.SyncOrders SET CreatedAt = ? WHERE Id = ?")) {
                ps.setTimestamp(1, Timestamp.valueOf(LocalDateTime.now().withNano(0).plusHours(1)));
                ps.setInt(2, baseId);
                ps.executeUpdate();
            }
            System.out.println("[changes] UPDATE id=" + baseId + " set CreatedAt only (single datetime col)");
            Thread.sleep(500);

            // 2d) UPDATE - multi-column mix (fixed + variable) => LOP_MODIFY_COLUMNS, stays raw in v2.
            try (PreparedStatement ps = conn.prepareStatement(
                    "UPDATE dbo.SyncOrders SET Amount = ?, Title = ? WHERE Id = ?")) {
                ps.setBigDecimal(1, new BigDecimal("88.8888"));
                ps.setString(2, "已修改-" + baseId);
                ps.setInt(3, baseId);
                ps.executeUpdate();
            }
            System.out.println("[changes] UPDATE id=" + baseId + " set Amount+Title (multi-col)");
            Thread.sleep(500);

            // 3) DELETE
            try (PreparedStatement ps = conn.prepareStatement(
                    "DELETE FROM dbo.SyncOrders WHERE Id = ?")) {
                ps.setInt(1, baseId + 1);
                ps.executeUpdate();
            }
            System.out.println("[changes] DELETE id=" + (baseId + 1));
        }

        System.out.println("[changes] done.");
    }

    private static String sysOr(String key, String def) {
        String v = System.getProperty(key);
        if (v == null || v.isBlank()) v = System.getenv(key.toUpperCase());
        return (v == null || v.isBlank()) ? def : v;
    }
}
