package com.analytics.common;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MetricsTest {

    private static final Instant START = Instant.parse("2026-08-14T10:15:00Z");
    private static final Instant END = Instant.parse("2026-08-14T10:16:00Z");
    private static final Instant GEN = Instant.parse("2026-08-14T10:16:02Z");

    private static Metrics metrics(long eventCount, long orderCount, String revenue) {
        return new Metrics(
                START, END, Metrics.DIMENSION_CATEGORY, "ELECTRONICS",
                eventCount, orderCount, new BigDecimal(revenue), 7L, false, GEN);
    }

    @Test
    @DisplayName("average order value is derived from revenue and order count")
    void averageOrderValue() {
        assertEquals(new BigDecimal("25.00"), metrics(100, 4, "100.00").averageOrderValue());
    }

    @Test
    @DisplayName("average order value rounds HALF_UP to scale 2")
    void averageOrderValueRounds() {
        // 100.00 / 3 = 33.333... -> 33.33
        assertEquals(new BigDecimal("33.33"), metrics(100, 3, "100.00").averageOrderValue());
        // 100.00 / 8 = 12.5 -> 12.50
        assertEquals(new BigDecimal("12.50"), metrics(100, 8, "100.00").averageOrderValue());
    }

    @Test
    @DisplayName("an empty window yields zero average rather than a divide by zero")
    void averageOrderValueWithNoOrders() {
        BigDecimal avg = metrics(50, 0, "0").averageOrderValue();
        assertEquals(BigDecimal.ZERO.setScale(2), avg);
        assertEquals(2, avg.scale());
    }

    @Test
    @DisplayName("total revenue is normalised to scale 2")
    void revenueIsRescaled() {
        assertEquals(new BigDecimal("100.00"), metrics(10, 1, "100").totalRevenue());
        assertEquals(new BigDecimal("100.46"), metrics(10, 1, "100.455").totalRevenue());
    }

    @Test
    @DisplayName("window length is reported in seconds")
    void windowSeconds() {
        assertEquals(60L, metrics(1, 1, "1.00").windowSeconds());
    }

    @Test
    @DisplayName("redis key format is stable and shared by writer and reader")
    void redisKeyFormat() {
        assertEquals(
                "metrics:CATEGORY:ELECTRONICS:" + START.toEpochMilli(),
                metrics(1, 1, "1.00").redisKey());
    }

    @Test
    @DisplayName("static and instance redis key builders agree")
    void redisKeyBuildersAgree() {
        Metrics m = metrics(1, 1, "1.00");
        assertEquals(m.redisKey(), Metrics.redisKey(m.dimension(), m.dimensionValue(), m.windowStart()));
    }

    @Test
    @DisplayName("window must be non-empty and correctly ordered")
    void rejectsInvalidWindow() {
        assertThrows(IllegalArgumentException.class, () -> new Metrics(
                END, START, Metrics.DIMENSION_GLOBAL, Metrics.DIMENSION_GLOBAL,
                1, 1, BigDecimal.ONE, 1, false, GEN));
        assertThrows(IllegalArgumentException.class, () -> new Metrics(
                START, START, Metrics.DIMENSION_GLOBAL, Metrics.DIMENSION_GLOBAL,
                1, 1, BigDecimal.ONE, 1, false, GEN));
    }

    @Test
    @DisplayName("order count cannot exceed total event count")
    void rejectsOrderCountAboveEventCount() {
        assertThrows(IllegalArgumentException.class, () -> metrics(2, 3, "1.00"));
    }

    @Test
    @DisplayName("negative counters and revenue are rejected")
    void rejectsNegatives() {
        assertThrows(IllegalArgumentException.class, () -> metrics(-1, 0, "1.00"));
        assertThrows(IllegalArgumentException.class, () -> metrics(5, -1, "1.00"));
        assertThrows(IllegalArgumentException.class, () -> metrics(5, 1, "-0.01"));
        assertThrows(IllegalArgumentException.class, () -> new Metrics(
                START, END, Metrics.DIMENSION_GLOBAL, Metrics.DIMENSION_GLOBAL,
                5, 1, BigDecimal.ONE, -1, false, GEN));
    }

    @Test
    @DisplayName("null required fields are rejected")
    void rejectsNulls() {
        assertThrows(NullPointerException.class, () -> new Metrics(
                null, END, Metrics.DIMENSION_GLOBAL, Metrics.DIMENSION_GLOBAL,
                1, 1, BigDecimal.ONE, 1, false, GEN));
        assertThrows(NullPointerException.class, () -> new Metrics(
                START, END, Metrics.DIMENSION_GLOBAL, Metrics.DIMENSION_GLOBAL,
                1, 1, null, 1, false, GEN));
    }
}
