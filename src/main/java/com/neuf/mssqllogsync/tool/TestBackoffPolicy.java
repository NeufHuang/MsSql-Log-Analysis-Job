package com.neuf.mssqllogsync.tool;

import com.neuf.mssqllogsync.source.BackoffPolicy;

import java.io.EOFException;
import java.net.SocketException;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTransientConnectionException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Standalone validator for {@link BackoffPolicy} — exercises:
 *   1) {@code isTransient(...)} classification table
 *   2) retry → recover → succeed-on-attempt-N happy path
 *   3) maxAttempts exhaustion → original exception bubbles up
 *   4) non-transient exception → no retry, immediate throw
 *
 * <p>Run via:
 * <pre>java -cp target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar \
 *     com.neuf.mssqllogsync.tool.TestBackoffPolicy</pre>
 */
public class TestBackoffPolicy {

    public static void main(String[] args) throws Exception {
        int pass = 0;
        int fail = 0;

        // ---------------- isTransient() classification ----------------
        Object[][] cases = new Object[][]{
                {new SQLTransientConnectionException("any"),                 true,  "SQLTransientConnectionException"},
                {new SQLNonTransientConnectionException("any"),              true,  "SQLNonTransientConnectionException"},
                {new SocketException("Connection reset"),                    true,  "SocketException"},
                {new EOFException("eof"),                                    true,  "EOFException"},
                {new SQLException("Connection reset by peer"),               true,  "SQLException(connection reset)"},
                {new SQLException("Login timed out"),                        true,  "SQLException(login timed out)"},
                {new SQLException("The connection is closed."),              true,  "SQLException(connection is closed)"},
                {new SQLException("The TCP/IP connection has failed."),      true,  "SQLException(tcp/ip)"},
                {new SQLException("Some random SQL error", "42000", 1234),   false, "SQLException(generic)"},
                {new IllegalArgumentException("bad arg"),                    false, "IllegalArgumentException"},
                {new RuntimeException(new SQLException("Connection reset")), true,  "wrapped SQLException(connection reset)"},
                {null,                                                       false, "null"},
        };
        System.out.println("=== isTransient classification ===");
        for (Object[] c : cases) {
            Throwable t = (Throwable) c[0];
            boolean expected = (Boolean) c[1];
            String label = (String) c[2];
            boolean got = BackoffPolicy.isTransient(t);
            boolean ok = got == expected;
            System.out.printf("  [%s] expected=%s got=%s  %s%n",
                    ok ? "PASS" : "FAIL", expected, got, label);
            if (ok) pass++; else fail++;
        }

        // ---------------- retry succeeds on attempt N ----------------
        System.out.println();
        System.out.println("=== retry succeeds on attempt 3 of 5 ===");
        BackoffPolicy fast = new BackoffPolicy(5, 50, 200, 2.0, 0.0);
        AtomicInteger calls = new AtomicInteger();
        AtomicInteger recoveries = new AtomicInteger();
        AtomicInteger retryTicks = new AtomicInteger();
        long t0 = System.currentTimeMillis();
        String result = fast.execute("test-recover",
                () -> {
                    int n = calls.incrementAndGet();
                    if (n < 3) throw new SocketException("simulated reset #" + n);
                    return "ok-on-attempt-" + n;
                },
                recoveries::incrementAndGet,
                attempt -> retryTicks.incrementAndGet());
        long elapsed = System.currentTimeMillis() - t0;
        boolean ok1 = "ok-on-attempt-3".equals(result) && calls.get() == 3
                && recoveries.get() == 2 && retryTicks.get() == 2 && elapsed >= 150;
        System.out.printf("  [%s] result=%s calls=%d recoveries=%d retryTicks=%d elapsed=%dms%n",
                ok1 ? "PASS" : "FAIL", result, calls.get(), recoveries.get(), retryTicks.get(), elapsed);
        if (ok1) pass++; else fail++;

        // ---------------- retry exhausted ----------------
        System.out.println();
        System.out.println("=== retry exhausted (3 attempts, all transient) ===");
        BackoffPolicy small = new BackoffPolicy(3, 20, 50, 2.0, 0.0);
        AtomicInteger c2 = new AtomicInteger();
        Exception thrown = null;
        try {
            small.execute("test-exhaust",
                    () -> { c2.incrementAndGet(); throw new SocketException("always fail"); },
                    null, null);
        } catch (Exception ex) {
            thrown = ex;
        }
        boolean ok2 = thrown instanceof SocketException && c2.get() == 3;
        System.out.printf("  [%s] thrown=%s calls=%d%n",
                ok2 ? "PASS" : "FAIL", thrown == null ? "null" : thrown.getClass().getSimpleName(), c2.get());
        if (ok2) pass++; else fail++;

        // ---------------- non-transient → no retry ----------------
        System.out.println();
        System.out.println("=== non-transient throws immediately (1 call) ===");
        AtomicInteger c3 = new AtomicInteger();
        Exception thrown2 = null;
        try {
            small.execute("test-non-transient",
                    () -> { c3.incrementAndGet(); throw new IllegalArgumentException("bad input"); },
                    null, null);
        } catch (Exception ex) {
            thrown2 = ex;
        }
        boolean ok3 = thrown2 instanceof IllegalArgumentException && c3.get() == 1;
        System.out.printf("  [%s] thrown=%s calls=%d%n",
                ok3 ? "PASS" : "FAIL", thrown2 == null ? "null" : thrown2.getClass().getSimpleName(), c3.get());
        if (ok3) pass++; else fail++;

        System.out.println();
        System.out.printf("=== TOTAL: pass=%d fail=%d ===%n", pass, fail);
        if (fail > 0) System.exit(1);
    }
}
