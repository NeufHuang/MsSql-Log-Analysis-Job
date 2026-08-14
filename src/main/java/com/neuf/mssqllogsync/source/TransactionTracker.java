package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.event.ChangeEvent;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Buffers row changes by SQL Server Transaction ID and releases them only after
 * the matching commit log record is observed.
 */
public class TransactionTracker implements Serializable {
    private static final long serialVersionUID = 1L;

    private final int maxTransactions;
    private final int maxEventsPerTransaction;
    private final LinkedHashMap<String, TransactionBuffer> buffers = new LinkedHashMap<>();

    public TransactionTracker(int maxTransactions, int maxEventsPerTransaction) {
        if (maxTransactions <= 0) throw new IllegalArgumentException("maxTransactions must be positive");
        if (maxEventsPerTransaction <= 0) throw new IllegalArgumentException("maxEventsPerTransaction must be positive");
        this.maxTransactions = maxTransactions;
        this.maxEventsPerTransaction = maxEventsPerTransaction;
    }

    public void restore(Collection<TransactionBuffer> restored) {
        buffers.clear();
        if (restored == null) return;
        for (TransactionBuffer b : restored) {
            if (b == null || isBlank(b.transactionId)) continue;
            buffers.put(b.transactionId, new TransactionBuffer(b));
        }
    }

    public List<TransactionBuffer> snapshot() {
        List<TransactionBuffer> out = new ArrayList<>(buffers.size());
        for (TransactionBuffer b : buffers.values()) {
            out.add(new TransactionBuffer(b));
        }
        return out;
    }

    public void begin(String tranId, String lsn, String transactionName) {
        begin(tranId, lsn, transactionName, -1L);
    }

    public void begin(String tranId, String lsn, String transactionName, long beginTimeMs) {
        if (isBlank(tranId)) return;
        TransactionBuffer buffer = buffers.computeIfAbsent(tranId, TransactionBuffer::new);
        if (buffer.beginLsn == null) buffer.beginLsn = lsn;
        if (buffer.beginTimeMs < 0 && beginTimeMs > 0) buffer.beginTimeMs = beginTimeMs;
        if (transactionName != null && !transactionName.isBlank()) buffer.transactionName = transactionName;
        buffer.lastLsn = lsn;
        ensureTransactionLimit();
    }

    /** Oldest buffered transaction age in ms relative to {@code now}; -1 when no active buffers. */
    public long oldestActiveTransactionAgeMs(long now) {
        long oldest = Long.MAX_VALUE;
        boolean any = false;
        for (TransactionBuffer b : buffers.values()) {
            if (b.beginTimeMs > 0 && b.beginTimeMs < oldest) {
                oldest = b.beginTimeMs;
                any = true;
            }
        }
        return any ? Math.max(0, now - oldest) : -1L;
    }

    public void markSavepoint(String tranId, String lsn) {
        if (isBlank(tranId)) return;
        TransactionBuffer buffer = buffers.computeIfAbsent(tranId, TransactionBuffer::new);
        buffer.savepointEventCounts.add(buffer.events.size());
        buffer.lastLsn = lsn;
        ensureTransactionLimit();
    }

    public int rollbackToSavepoint(String tranId, String lsn) {
        TransactionBuffer buffer = buffers.get(tranId);
        if (buffer == null || buffer.savepointEventCounts.isEmpty()) return 0;
        int keep = buffer.savepointEventCounts.remove(buffer.savepointEventCounts.size() - 1);
        int dropped = buffer.events.size() - keep;
        while (buffer.events.size() > keep) {
            buffer.events.remove(buffer.events.size() - 1);
        }
        buffer.lastLsn = lsn;
        return dropped;
    }

    public boolean hasSavepoint(String tranId) {
        TransactionBuffer buffer = buffers.get(tranId);
        return buffer != null && !buffer.savepointEventCounts.isEmpty();
    }

    public void buffer(String tranId, String lsn, ChangeEvent event) {
        if (isBlank(tranId)) {
            throw new IllegalStateException("Cannot buffer row event without Transaction ID at lsn=" + lsn);
        }
        TransactionBuffer buffer = buffers.computeIfAbsent(tranId, TransactionBuffer::new);
        buffer.events.add(event);
        buffer.lastLsn = lsn;
        if (buffer.events.size() > maxEventsPerTransaction) {
            throw new IllegalStateException("Transaction " + tranId + " exceeded max buffered events="
                    + maxEventsPerTransaction + "; refusing to emit potentially uncommitted data");
        }
        ensureTransactionLimit();
    }

    public List<ChangeEvent> commit(String tranId) {
        TransactionBuffer buffer = buffers.remove(tranId);
        if (buffer == null || buffer.events.isEmpty()) return Collections.emptyList();
        return new ArrayList<>(buffer.events);
    }

    public int abort(String tranId) {
        TransactionBuffer buffer = buffers.remove(tranId);
        return buffer == null ? 0 : buffer.events.size();
    }

    public int activeTransactions() {
        return buffers.size();
    }

    public int bufferedEvents() {
        int total = 0;
        for (TransactionBuffer b : buffers.values()) total += b.events.size();
        return total;
    }

    private void ensureTransactionLimit() {
        if (buffers.size() > maxTransactions) {
            throw new IllegalStateException("Active transaction buffer count " + buffers.size()
                    + " exceeded maxTransactions=" + maxTransactions
                    + "; refusing to emit potentially uncommitted data");
        }
    }

    static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    public static final class TransactionBuffer implements Serializable {
        private static final long serialVersionUID = 1L;

        private String transactionId;
        private String transactionName;
        private String beginLsn;
        private long beginTimeMs = -1L;
        private String lastLsn;
        private List<ChangeEvent> events = new ArrayList<>();
        private List<Integer> savepointEventCounts = new ArrayList<>();

        public TransactionBuffer() {}

        TransactionBuffer(String transactionId) {
            this.transactionId = transactionId;
        }

        TransactionBuffer(TransactionBuffer other) {
            this.transactionId = other.transactionId;
            this.transactionName = other.transactionName;
            this.beginLsn = other.beginLsn;
            this.beginTimeMs = other.beginTimeMs;
            this.lastLsn = other.lastLsn;
            this.events = new ArrayList<>(other.events);
            this.savepointEventCounts = new ArrayList<>(other.savepointEventCounts);
        }

        public String getTransactionId() { return transactionId; }
        public void setTransactionId(String transactionId) { this.transactionId = transactionId; }
        public String getTransactionName() { return transactionName; }
        public void setTransactionName(String transactionName) { this.transactionName = transactionName; }
        public String getBeginLsn() { return beginLsn; }
        public void setBeginLsn(String beginLsn) { this.beginLsn = beginLsn; }
        public long getBeginTimeMs() { return beginTimeMs; }
        public void setBeginTimeMs(long beginTimeMs) { this.beginTimeMs = beginTimeMs; }
        public String getLastLsn() { return lastLsn; }
        public void setLastLsn(String lastLsn) { this.lastLsn = lastLsn; }
        public List<ChangeEvent> getEvents() { return events; }
        public void setEvents(List<ChangeEvent> events) {
            this.events = events == null ? new ArrayList<>() : new ArrayList<>(events);
        }
        public List<Integer> getSavepointEventCounts() { return savepointEventCounts; }
        public void setSavepointEventCounts(List<Integer> savepointEventCounts) {
            this.savepointEventCounts = savepointEventCounts == null
                    ? new ArrayList<>()
                    : new ArrayList<>(savepointEventCounts);
        }
    }
}
