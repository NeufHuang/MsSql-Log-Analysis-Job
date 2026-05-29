package com.neuf.mssqllogsync.sink.serializer;

import com.neuf.mssqllogsync.event.ChangeEvent;

import java.io.Serializable;

/**
 * Pluggable conversion from {@link ChangeEvent} to wire bytes for a downstream message bus.
 *
 * <p>Implementations are expected to be cheap to construct and stateless after construction
 * so they can be safely reused across parallel sink subtasks. The {@link #format()} string
 * identifies the wire format ("debezium-json", "canal-json", "plain-json", ...).
 */
public interface ChangeEventSerializer extends Serializable {

    /** Stable format name; used in config matching and metrics tagging. */
    String format();

    /** Serialize the event payload (Kafka record value). Never null; may be empty bytes. */
    byte[] serializeValue(ChangeEvent event) throws Exception;

    /**
     * Serialize the message key (Kafka record key). Default: PK map JSON or null when no PK.
     * Implementations may override to use a different key shape.
     */
    default byte[] serializeKey(ChangeEvent event) throws Exception {
        return null;
    }
}
