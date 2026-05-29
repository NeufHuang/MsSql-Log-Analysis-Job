package com.neuf.mssqllogsync.sink.serializer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.neuf.mssqllogsync.event.ChangeEvent;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** Wire-format guarantees for the Debezium 2.x envelope. */
class DebeziumJsonSerializerTest {

    private final ObjectMapper M = new ObjectMapper();
    private final DebeziumJsonSerializer ser =
            new DebeziumJsonSerializer("mssql-log-sync", "1.0.0", "MsSqlSyncTest");

    @Test
    void insertEnvelope_hasNullBefore_andOpC() throws Exception {
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("Id", 1);
        after.put("Name", "alice");
        ChangeEvent e = ChangeEvent.insert("dbo", "SyncOrders",
                "00000028:000006c1:0002", "0000:000004cd", after);
        Map<String, Object> pk = new LinkedHashMap<>();
        pk.put("Id", 1);
        e.setPrimaryKey(pk);

        JsonNode root = M.readTree(ser.serializeValue(e));
        assertTrue(root.get("before").isNull(), "INSERT before must be null");
        assertEquals(1, root.get("after").get("Id").asInt());
        assertEquals("alice", root.get("after").get("Name").asText());
        assertEquals("c", root.get("op").asText());
        assertEquals("dbo", root.get("source").get("schema").asText());
        assertEquals("SyncOrders", root.get("source").get("table").asText());
        assertEquals("00000028:000006c1:0002", root.get("source").get("lsn").asText());
        assertEquals("MsSqlSyncTest", root.get("source").get("db").asText());
        assertEquals("mssql-log-sync", root.get("source").get("connector").asText());

        JsonNode key = M.readTree(ser.serializeKey(e));
        assertEquals(1, key.get("Id").asInt());
    }

    @Test
    void deleteEnvelope_hasNullAfter_andOpD() throws Exception {
        Map<String, Object> before = new LinkedHashMap<>();
        before.put("Id", 9);
        ChangeEvent e = ChangeEvent.delete("dbo", "SyncOrders", "lsn", "tx", before);
        e.setPrimaryKey(before);

        JsonNode root = M.readTree(ser.serializeValue(e));
        assertEquals(9, root.get("before").get("Id").asInt());
        assertTrue(root.get("after").isNull(), "DELETE after must be null");
        assertEquals("d", root.get("op").asText());
    }

    @Test
    void updateFullEnvelope_carriesBeforeAndAfter() throws Exception {
        Map<String, Object> before = new LinkedHashMap<>();
        before.put("Id", 7);
        before.put("Status", "NEW");
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("Id", 7);
        after.put("Status", "PAID");
        ChangeEvent e = ChangeEvent.updateFull("dbo", "SyncOrders", "lsn", "tx", before, after);
        Map<String, Object> pk = new LinkedHashMap<>();
        pk.put("Id", 7);
        e.setPrimaryKey(pk);

        JsonNode root = M.readTree(ser.serializeValue(e));
        assertEquals("u", root.get("op").asText());
        assertEquals("NEW", root.get("before").get("Status").asText());
        assertEquals("PAID", root.get("after").get("Status").asText());
    }

    @Test
    void updateColumnsEnvelope_synthesizesBeforeAfterFromChangedColumns() throws Exception {
        Map<String, ChangeEvent.ColumnChange> changed = new LinkedHashMap<>();
        changed.put("Status", new ChangeEvent.ColumnChange("NEW", "PAID"));
        ChangeEvent e = ChangeEvent.updateColumns("dbo", "SyncOrders", "lsn", "tx", changed, null);

        JsonNode root = M.readTree(ser.serializeValue(e));
        assertEquals("u", root.get("op").asText());
        assertEquals("NEW", root.get("before").get("Status").asText());
        assertEquals("PAID", root.get("after").get("Status").asText());
    }

    @Test
    void updateRawEnvelope_hasNullBeforeAfter_andRawUnderSource() throws Exception {
        Map<String, Object> raw = new LinkedHashMap<>();
        raw.put("offset", 12);
        raw.put("hex", "DEAD");
        ChangeEvent e = ChangeEvent.updateRaw("dbo", "SyncOrders", "lsn", "tx", raw);

        JsonNode root = M.readTree(ser.serializeValue(e));
        assertEquals("u", root.get("op").asText());
        assertTrue(root.get("before").isNull());
        assertTrue(root.get("after").isNull());
        assertNotNull(root.get("source").get("raw"));
        assertEquals(12, root.get("source").get("raw").get("offset").asInt());
    }

    @Test
    void serializeKey_returnsNullWhenNoPk() throws Exception {
        ChangeEvent e = ChangeEvent.updateRaw("dbo", "X", "lsn", "tx", new LinkedHashMap<>());
        // primaryKey not set
        assertNull(ser.serializeKey(e));
    }

    @Test
    void format_isDebeziumJson() {
        assertEquals("debezium-json", ser.format());
    }

    @Test
    void opCode_unknownOp_fallsBackToR() throws Exception {
        ChangeEvent e = new ChangeEvent();
        e.setOp(null);
        e.setSchema("dbo");
        e.setTable("X");
        JsonNode root = M.readTree(ser.serializeValue(e));
        assertEquals("r", root.get("op").asText());
    }
}
