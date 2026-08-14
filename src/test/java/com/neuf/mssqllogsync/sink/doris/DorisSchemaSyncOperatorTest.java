package com.neuf.mssqllogsync.sink.doris;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.assertEquals;

class DorisSchemaSyncOperatorTest {

    @Test
    void infersConservativeDorisTypes() {
        assertEquals("BOOLEAN", DorisSchemaSyncOperator.inferDorisType(true));
        assertEquals("INT", DorisSchemaSyncOperator.inferDorisType(12));
        assertEquals("BIGINT", DorisSchemaSyncOperator.inferDorisType(12L));
        assertEquals("DOUBLE", DorisSchemaSyncOperator.inferDorisType(1.25d));
        assertEquals("DECIMAL(9,4)", DorisSchemaSyncOperator.inferDorisType(new BigDecimal("12345.6789")));
        assertEquals("DATE", DorisSchemaSyncOperator.inferDorisType(LocalDate.of(2026, 6, 16)));
        assertEquals("DATETIME(6)", DorisSchemaSyncOperator.inferDorisType(LocalDateTime.of(2026, 6, 16, 12, 0)));
        assertEquals("STRING", DorisSchemaSyncOperator.inferDorisType("text"));
        assertEquals("STRING", DorisSchemaSyncOperator.inferDorisType(null));
    }

    @Test
    void decimalOverDorisPrecisionFallsBackToString() {
        assertEquals("STRING", DorisSchemaSyncOperator.inferDorisType(new BigDecimal("123456789012345678901234567890123456789.1234")));
    }
}
