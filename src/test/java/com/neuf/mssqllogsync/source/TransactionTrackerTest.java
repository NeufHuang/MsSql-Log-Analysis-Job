package com.neuf.mssqllogsync.source;

import com.neuf.mssqllogsync.event.ChangeEvent;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TransactionTrackerTest {

    @Test
    void commitFlushesBufferedEventsInOrder() {
        TransactionTracker tracker = new TransactionTracker(10, 10);
        tracker.begin("tx1", "lsn0", "user_transaction");
        tracker.buffer("tx1", "lsn1", insert(1));
        tracker.buffer("tx1", "lsn2", insert(2));

        List<ChangeEvent> committed = tracker.commit("tx1");

        assertEquals(2, committed.size());
        assertEquals(1, committed.get(0).getAfter().get("Id"));
        assertEquals(2, committed.get(1).getAfter().get("Id"));
        assertEquals(0, tracker.activeTransactions());
    }

    @Test
    void abortDropsBufferedEvents() {
        TransactionTracker tracker = new TransactionTracker(10, 10);
        tracker.begin("tx1", "lsn0", "user_transaction");
        tracker.buffer("tx1", "lsn1", insert(1));

        assertEquals(1, tracker.abort("tx1"));
        assertTrue(tracker.commit("tx1").isEmpty());
    }

    @Test
    void interleavedTransactionsAreIndependent() {
        TransactionTracker tracker = new TransactionTracker(10, 10);
        tracker.buffer("tx1", "lsn1", insert(1));
        tracker.buffer("tx2", "lsn2", insert(2));
        tracker.buffer("tx1", "lsn3", insert(3));

        assertEquals(List.of(2), ids(tracker.commit("tx2")));
        assertEquals(List.of(1, 3), ids(tracker.commit("tx1")));
    }

    @Test
    void savepointRollbackDropsEventsAfterMarker() {
        TransactionTracker tracker = new TransactionTracker(10, 10);
        tracker.buffer("tx1", "lsn1", insert(1));
        tracker.markSavepoint("tx1", "lsn2");
        tracker.buffer("tx1", "lsn3", insert(2));
        tracker.buffer("tx1", "lsn4", insert(3));

        assertEquals(2, tracker.rollbackToSavepoint("tx1", "lsn5"));

        assertEquals(List.of(1), ids(tracker.commit("tx1")));
    }

    @Test
    void snapshotRestorePreservesActiveBuffers() {
        TransactionTracker tracker = new TransactionTracker(10, 10);
        tracker.begin("tx1", "lsn0", "user_transaction");
        tracker.buffer("tx1", "lsn1", insert(1));

        TransactionTracker restored = new TransactionTracker(10, 10);
        restored.restore(tracker.snapshot());

        assertEquals(List.of(1), ids(restored.commit("tx1")));
    }

    @Test
    void exceedingEventLimitFailsInsteadOfForceEmitting() {
        TransactionTracker tracker = new TransactionTracker(10, 1);
        tracker.buffer("tx1", "lsn1", insert(1));

        assertThrows(IllegalStateException.class, () -> tracker.buffer("tx1", "lsn2", insert(2)));
    }

    @Test
    void exceedingTransactionLimitFailsInsteadOfForceEmitting() {
        TransactionTracker tracker = new TransactionTracker(1, 10);
        tracker.buffer("tx1", "lsn1", insert(1));

        assertThrows(IllegalStateException.class, () -> tracker.buffer("tx2", "lsn2", insert(2)));
    }

    private static ChangeEvent insert(int id) {
        LinkedHashMap<String, Object> row = new LinkedHashMap<>();
        row.put("Id", id);
        ChangeEvent e = ChangeEvent.insert("dbo", "T", "lsn" + id, "tx", row);
        e.setPrimaryKey(row);
        return e;
    }

    private static List<Integer> ids(List<ChangeEvent> events) {
        return events.stream().map(e -> (Integer) e.getAfter().get("Id")).collect(java.util.stream.Collectors.toList());
    }
}
