package com.neuf.mssqllogsync.tool;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * Diagnostic helper: dumps every fn_dblog row for a given Transaction ID with
 * NO operation/context filtering, so we can see whether SQL Server represents
 * the data change of a LOP_MODIFY_COLUMNS-only transaction in some other
 * operation type that our regular reader filters out.
 *
 * <p>Usage: {@code java -DtxId=0000:000003cc -DbeforeLsn=00000028:00000260:0000 \
 *                     -cp ... com.neuf.mssqllogsync.tool.InspectTransaction}
 */
public class InspectTransaction {

    public static void main(String[] args) throws SQLException {
        String host = sysOr("host", "192.168.123.11");
        int    port = Integer.parseInt(sysOr("port", "1433"));
        String user = sysOr("dbUser", "sa");
        String pwd  = sysOr("dbPassword", "Test@123456");
        String db   = sysOr("db", "MsSqlSyncTest");
        String txId = sysOr("txId", "0000:000003cc");

        String url = String.format(
                "jdbc:sqlserver://%s:%d;databaseName=%s;user=%s;password=%s;encrypt=true;trustServerCertificate=true",
                host, port, db, user, pwd);

        String sql =
                "SELECT [Current LSN], [Operation], [Context], [AllocUnitName], " +
                "       DATALENGTH([RowLog Contents 0]) AS L0, " +
                "       DATALENGTH([RowLog Contents 1]) AS L1, " +
                "       DATALENGTH([RowLog Contents 2]) AS L2, " +
                "       DATALENGTH([RowLog Contents 3]) AS L3, " +
                "       [Offset in Row], [Log Record Length] " +
                "FROM sys.fn_dblog(NULL, NULL) " +
                "WHERE [Transaction ID] = ? " +
                "ORDER BY [Current LSN]";

        try (Connection conn = DriverManager.getConnection(url);
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, txId);
            try (ResultSet rs = ps.executeQuery()) {
                System.out.printf("%-30s %-22s %-22s %-30s %5s %5s %5s %5s %8s %8s%n",
                        "LSN", "Operation", "Context", "AllocUnitName",
                        "L0", "L1", "L2", "L3", "OffsetInRow", "RowLogLen");
                while (rs.next()) {
                    System.out.printf("%-30s %-22s %-22s %-30s %5s %5s %5s %5s %8s %8s%n",
                            n(rs.getString(1)), n(rs.getString(2)), n(rs.getString(3)), n(rs.getString(4)),
                            n(rs.getObject(5)), n(rs.getObject(6)), n(rs.getObject(7)), n(rs.getObject(8)),
                            n(rs.getObject(9)), n(rs.getObject(10)));
                }
            }
        }
    }

    private static String n(Object o) { return o == null ? "-" : o.toString(); }

    private static String sysOr(String key, String def) {
        String v = System.getProperty(key);
        if (v == null || v.isBlank()) v = System.getenv(key.toUpperCase());
        return (v == null || v.isBlank()) ? def : v;
    }
}
