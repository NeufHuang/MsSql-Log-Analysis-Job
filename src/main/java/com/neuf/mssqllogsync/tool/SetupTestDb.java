package com.neuf.mssqllogsync.tool;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * One-shot helper that creates the test database and table used to validate v1.
 *
 * <p>Run via: {@code mvn exec:java -Dexec.mainClass=com.neuf.mssqllogsync.tool.SetupTestDb}
 *
 * <p>Reads connection info from system properties / env:
 *   url      -- jdbc url to master (defaults to localhost test instance)
 *   user     -- sa
 *   password -- Test@123456
 *   db       -- target db name (default: MsSqlSyncTest)
 */
public class SetupTestDb {

    public static void main(String[] args) throws SQLException {
        String host = sysOr("host", "192.168.123.11");
        int    port = Integer.parseInt(sysOr("port", "1433"));
        String user = sysOr("dbUser", "sa");
        String pwd  = sysOr("dbPassword", "Test@123456");
        String db   = sysOr("db", "MsSqlSyncTest");

        String urlMaster = String.format(
                "jdbc:sqlserver://%s:%d;databaseName=master;user=%s;password=%s;encrypt=true;trustServerCertificate=true",
                host, port, user, pwd);
        String urlDb = String.format(
                "jdbc:sqlserver://%s:%d;databaseName=%s;user=%s;password=%s;encrypt=true;trustServerCertificate=true",
                host, port, db, user, pwd);

        System.out.println("[setup] connecting to master ...");
        System.out.println("[setup] urlMaster=" + urlMaster.replaceAll("password=[^;]+", "password=***"));
        try (Connection conn = DriverManager.getConnection(urlMaster);
             Statement st = conn.createStatement()) {
            st.execute("IF DB_ID(N'" + db + "') IS NULL CREATE DATABASE [" + db + "];");
            st.execute("ALTER DATABASE [" + db + "] SET RECOVERY FULL;");
            System.out.println("[setup] database " + db + " ready (RECOVERY=FULL)");
        }

        try (Connection conn = DriverManager.getConnection(urlDb);
             Statement st = conn.createStatement()) {
            // Take a full backup once so the log chain is initialized.
            st.execute("BACKUP DATABASE [" + db + "] TO DISK = N'NUL';");

            // Drop & recreate test table.
            st.execute(
                "IF OBJECT_ID(N'dbo.SyncOrders', N'U') IS NOT NULL DROP TABLE dbo.SyncOrders;\n" +
                "CREATE TABLE dbo.SyncOrders (\n" +
                "  Id           INT          NOT NULL PRIMARY KEY,\n" +
                "  Code         VARCHAR(32)  NOT NULL,\n" +
                "  Title        NVARCHAR(64) NULL,\n" +
                "  Amount       DECIMAL(18,4) NOT NULL,\n" +
                "  CreatedAt    DATETIME2(3)  NOT NULL,\n" +
                "  IsActive     BIT           NULL\n" +
                ");\n" +
                "ALTER TABLE dbo.SyncOrders REBUILD WITH (DATA_COMPRESSION = NONE);"
            );
            System.out.println("[setup] table dbo.SyncOrders ready");
        }
        System.out.println("[setup] done.");
    }

    private static String sysOr(String key, String def) {
        String v = System.getProperty(key);
        if (v == null || v.isBlank()) v = System.getenv(key.toUpperCase());
        return (v == null || v.isBlank()) ? def : v;
    }
}
