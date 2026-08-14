package com.neuf.mssqllogsync;

import com.neuf.mssqllogsync.event.ChangeEvent;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MsSqlLogAnalysisJobTest {

    private static ChangeEvent event(String table, Map<String, Object> pk) {
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("Id", pk == null ? 0 : pk.get("Id"));
        ChangeEvent e = ChangeEvent.insert("dbo", table, "lsn", "tx", after);
        e.setPrimaryKey(pk);
        return e;
    }

    @Test
    void samePrimaryKeyMapsToSameKey() {
        Map<String, Object> pk = Map.of("Id", 1001);
        assertEquals(MsSqlLogAnalysisJob.pkKey(event("Orders", pk)),
                MsSqlLogAnalysisJob.pkKey(event("Orders", pk)));
    }

    @Test
    void differentPrimaryKeysOfSameTableMapToDifferentKeys() {
        assertNotEquals(
                MsSqlLogAnalysisJob.pkKey(event("Orders", Map.of("Id", 1001))),
                MsSqlLogAnalysisJob.pkKey(event("Orders", Map.of("Id", 1002))));
    }

    @Test
    void sameKeyAcrossDifferentTablesStaysDistinct() {
        assertNotEquals(
                MsSqlLogAnalysisJob.pkKey(event("Orders", Map.of("Id", 1001))),
                MsSqlLogAnalysisJob.pkKey(event("Customers", Map.of("Id", 1001))));
    }

    @Test
    void noPrimaryKeyFallsBackToTableKey() {
        assertEquals("dbo.Orders", MsSqlLogAnalysisJob.pkKey(event("Orders", null)));
        assertEquals("dbo.Orders", MsSqlLogAnalysisJob.pkKey(event("Orders", new LinkedHashMap<>())));
    }

    @Test
    void compositeKeyIsStableRegardlessOfInsertionOrder() {
        Map<String, Object> pkA = new LinkedHashMap<>();
        pkA.put("Region", "EU");
        pkA.put("Id", 7);
        Map<String, Object> pkB = new LinkedHashMap<>();
        pkB.put("Id", 7);
        pkB.put("Region", "EU");

        assertEquals(MsSqlLogAnalysisJob.pkKey(event("Orders", pkA)),
                MsSqlLogAnalysisJob.pkKey(event("Orders", pkB)));
        assertTrue(MsSqlLogAnalysisJob.pkKey(event("Orders", pkA)).startsWith("dbo.Orders#"));
    }
}
