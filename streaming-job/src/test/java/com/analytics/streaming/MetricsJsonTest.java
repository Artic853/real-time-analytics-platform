package com.analytics.streaming;

import com.analytics.common.Metrics;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetricsJsonTest {

    @Test
    @DisplayName("output is byte for byte the example in docs/EVENT_SCHEMA.md")
    void matchesTheDocumentedExample() {
        // Copied from the contract. If this test fails, either the contract changed or this
        // encoder drifted from it, and both are breaking changes for analytics-api.
        Metrics metrics = new Metrics(
                Instant.parse("2026-08-14T10:15:00Z"),
                Instant.parse("2026-08-14T10:16:00Z"),
                Metrics.DIMENSION_CATEGORY,
                "ELECTRONICS",
                1842L,
                147L,
                new BigDecimal("62431.55"),
                1203L,
                false,
                Instant.parse("2026-08-14T10:16:02.418Z"));

        assertEquals("{\"windowStart\":\"2026-08-14T10:15:00.000Z\","
                        + "\"windowEnd\":\"2026-08-14T10:16:00.000Z\","
                        + "\"dimension\":\"CATEGORY\","
                        + "\"dimensionValue\":\"ELECTRONICS\","
                        + "\"eventCount\":1842,"
                        + "\"orderCount\":147,"
                        + "\"totalRevenue\":62431.55,"
                        + "\"uniqueUsers\":1203,"
                        + "\"anomaly\":false,"
                        + "\"generatedAt\":\"2026-08-14T10:16:02.418Z\"}",
                MetricsJson.toJson(metrics));
    }

    @Test
    @DisplayName("timestamps keep exactly three fractional digits, even on a whole second")
    void fixedWidthTimestamps() {
        // ISO_INSTANT drops the fraction entirely at 10:15:00, which is what forced every
        // consumer in this system to handle a format that changes shape with the value.
        assertEquals("2026-08-14T10:15:00.000Z", MetricsJson.format(Instant.parse("2026-08-14T10:15:00Z")));
        assertEquals("2026-08-14T10:15:00.123Z", MetricsJson.format(Instant.parse("2026-08-14T10:15:00.123Z")));
        // Sub-millisecond precision is truncated, matching the producer.
        assertEquals("2026-08-14T10:15:00.123Z",
                MetricsJson.format(Instant.parse("2026-08-14T10:15:00.123999Z")));
    }

    @Test
    @DisplayName("revenue is an unquoted JSON number at scale 2")
    void revenueIsANumberAtScaleTwo() {
        assertTrue(json(new BigDecimal("100")).contains("\"totalRevenue\":100.00"),
                "a whole amount must still carry two decimal places");
        assertTrue(json(new BigDecimal("0")).contains("\"totalRevenue\":0.00"));
        // toPlainString, not toString: the latter can emit 1E+3 for large values.
        assertTrue(json(new BigDecimal("1000000")).contains("\"totalRevenue\":1000000.00"));
        assertFalse(json(new BigDecimal("12.34")).contains("\"12.34\""),
                "revenue must never be quoted");
    }

    @Test
    @DisplayName("averageOrderValue is derived by the reader, never transmitted")
    void averageOrderValueIsNotSerialised() {
        assertFalse(json(new BigDecimal("100.00")).contains("averageOrderValue"));
    }

    @Test
    @DisplayName("the anomaly flag round trips as a JSON boolean")
    void anomalyFlag() {
        Metrics flagged = new Metrics(
                Instant.parse("2026-08-14T10:15:00Z"), Instant.parse("2026-08-14T10:16:00Z"),
                Metrics.DIMENSION_GLOBAL, Metrics.DIMENSION_GLOBAL,
                10L, 2L, new BigDecimal("5.00"), 3L, true, Instant.parse("2026-08-14T10:16:00Z"));
        assertTrue(MetricsJson.toJson(flagged).contains("\"anomaly\":true"));
    }

    @Test
    @DisplayName("characters that would break the JSON are escaped")
    void escaping() {
        StringBuilder sb = new StringBuilder();
        MetricsJson.escape(sb, "quote\" backslash\\ newline\n tab\t control\u0001");
        assertEquals("quote\\\" backslash\\\\ newline\\n tab\\t control\\u0001", sb.toString());
    }

    private static String json(BigDecimal revenue) {
        return MetricsJson.toJson(new Metrics(
                Instant.parse("2026-08-14T10:15:00Z"),
                Instant.parse("2026-08-14T10:16:00Z"),
                Metrics.DIMENSION_REGION,
                "AP_SOUTH",
                10L, 2L, revenue, 3L, false,
                Instant.parse("2026-08-14T10:16:00Z")));
    }
}
