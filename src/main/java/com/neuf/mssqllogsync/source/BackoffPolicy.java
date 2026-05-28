package com.neuf.mssqllogsync.source;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Bounded exponential backoff with jitter, used to retry transient JDBC failures
 * (network blip, SQL Server failover, login timeout) without crashing the Flink task.
 *
 * <p>After {@link #maxAttempts} consecutive failures, the original exception is rethrown
 * so the upstream Flink restart strategy can take over.
 */
public class BackoffPolicy implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(BackoffPolicy.class);

    private final int maxAttempts;
    private final long initialDelayMs;
    private final long maxDelayMs;
    private final double multiplier;
    private final double jitterRatio;

    public BackoffPolicy(int maxAttempts, long initialDelayMs, long maxDelayMs,
                         double multiplier, double jitterRatio) {
        this.maxAttempts = Math.max(1, maxAttempts);
        this.initialDelayMs = Math.max(1L, initialDelayMs);
        this.maxDelayMs = Math.max(initialDelayMs, maxDelayMs);
        this.multiplier = Math.max(1.0, multiplier);
        this.jitterRatio = Math.max(0.0, Math.min(1.0, jitterRatio));
    }

    /**
     * Decide whether a SQL exception is worth retrying. We treat anything that
     * looks like a transient connection problem as retryable.
     */
    public static boolean isTransient(Throwable t) {
        if (t == null) return false;
        // Walk causes — driver sometimes wraps the actual SQLException.
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            if (cur instanceof SQLTransientException) return true;
            if (cur instanceof SQLRecoverableException) return true;
            if (cur instanceof SQLNonTransientConnectionException) return true;
            if (cur instanceof java.net.SocketException) return true;
            if (cur instanceof java.net.SocketTimeoutException) return true;
            if (cur instanceof java.io.EOFException) return true;
            if (cur instanceof SQLException) {
                String msg = cur.getMessage();
                if (msg != null) {
                    String m = msg.toLowerCase();
                    if (m.contains("connection reset") ||
                        m.contains("connection is closed") ||
                        m.contains("connection refused") ||
                        m.contains("login timed out") ||
                        m.contains("login timeout") ||
                        m.contains("the connection was lost") ||
                        m.contains("socket") ||
                        m.contains("network-related") ||
                        m.contains("communication link") ||
                        m.contains("read timed out") ||
                        m.contains("the tcp/ip connection")) {
                        return true;
                    }
                }
            }
            if (cur == cur.getCause()) break; // safety
        }
        return false;
    }

    /**
     * Run {@code action}, retrying transient failures with exponential backoff.
     * Each retry first invokes {@code recover} so the caller can rebuild the
     * stale JDBC connection.
     *
     * @param actionName  short label used for logs ("fn_dblog poll", "rowFetch", ...)
     * @param action      the JDBC call to execute
     * @param recover     hook to reset/rebuild connection state before next attempt
     * @param onRetry     optional metric callback (attempt# → side-effect), nullable
     */
    public <T> T execute(String actionName,
                         SqlSupplier<T> action,
                         RecoverHook recover,
                         java.util.function.IntConsumer onRetry) throws Exception {
        Exception last = null;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                return action.get();
            } catch (Exception ex) {
                last = ex;
                if (!isTransient(ex)) {
                    throw ex;
                }
                if (attempt >= maxAttempts) {
                    LOG.error("{} failed after {} attempts (giving up, will rely on Flink restart strategy): {}",
                            actionName, attempt, ex.toString());
                    throw ex;
                }
                long delay = computeDelay(attempt);
                LOG.warn("{} transient failure (attempt {}/{}), backing off {}ms: {}",
                        actionName, attempt, maxAttempts, delay, ex.toString());
                if (onRetry != null) {
                    try { onRetry.accept(attempt); } catch (Exception ignored) {}
                }
                if (recover != null) {
                    try {
                        recover.run();
                    } catch (Exception rex) {
                        LOG.warn("{} recover hook failed (will retry anyway): {}", actionName, rex.toString());
                    }
                }
                sleepInterruptibly(delay);
            }
        }
        // Unreachable — loop either returns or throws.
        throw last != null ? last : new IllegalStateException("BackoffPolicy exhausted without exception");
    }

    private long computeDelay(int attempt) {
        // initialDelay * multiplier^(attempt-1), capped at maxDelay, plus +/- jitter
        double base = initialDelayMs * Math.pow(multiplier, attempt - 1);
        double capped = Math.min(base, maxDelayMs);
        if (jitterRatio > 0.0) {
            double j = capped * jitterRatio;
            double offset = (ThreadLocalRandom.current().nextDouble() * 2.0 - 1.0) * j;
            capped = Math.max(1.0, capped + offset);
        }
        return (long) capped;
    }

    private static void sleepInterruptibly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted during backoff sleep", ie);
        }
    }

    public int getMaxAttempts() { return maxAttempts; }

    /** A SQL operation that may throw any exception (typically SQLException). */
    @FunctionalInterface
    public interface SqlSupplier<T> {
        T get() throws Exception;
    }

    /** Hook to clean up / rebuild JDBC state between attempts. */
    @FunctionalInterface
    public interface RecoverHook {
        void run() throws Exception;
    }
}
