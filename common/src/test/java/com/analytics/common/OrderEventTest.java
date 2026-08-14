package com.analytics.common;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class OrderEventTest {

    private static final Instant TS = Instant.parse("2026-08-14T10:15:30.123Z");

    private static OrderEvent event(EventType type, String amount, int quantity) {
        return new OrderEvent(
                "o-1", "u-1", "p-1", quantity, new BigDecimal(amount),
                "ELECTRONICS", type, TS, "AP_SOUTH");
    }

    @Test
    @DisplayName("amount is normalised to scale 2 so equal money compares equal")
    void amountIsRescaled() {
        OrderEvent a = event(EventType.ORDER_CREATED, "10.5", 1);
        OrderEvent b = event(EventType.ORDER_CREATED, "10.50", 1);

        assertEquals(2, a.amount().scale());
        assertEquals(b, a, "10.5 and 10.50 must produce equal events after normalisation");
    }

    @Test
    @DisplayName("amount is rounded HALF_UP when it arrives with excess precision")
    void amountIsRoundedHalfUp() {
        assertEquals(new BigDecimal("10.13"), event(EventType.ORDER_CREATED, "10.125", 1).amount());
        assertEquals(new BigDecimal("10.12"), event(EventType.ORDER_CREATED, "10.124", 1).amount());
    }

    @Test
    @DisplayName("only ORDER_CREATED contributes to gross revenue")
    void revenueContributionCountsOnlyOrderCreated() {
        assertEquals(new BigDecimal("99.99"), event(EventType.ORDER_CREATED, "99.99", 1).revenueContribution());

        for (EventType type : EventType.values()) {
            if (type == EventType.ORDER_CREATED) {
                continue;
            }
            assertEquals(
                    BigDecimal.ZERO.setScale(2),
                    event(type, "99.99", 1).revenueContribution(),
                    type + " must not contribute revenue");
        }
    }

    @Test
    @DisplayName("revenue contribution is returned at scale 2 even when zero")
    void zeroRevenueHasScaleTwo() {
        assertEquals(2, event(EventType.PRODUCT_VIEWED, "0", 1).revenueContribution().scale());
    }

    @Test
    @DisplayName("quantity must be strictly positive")
    void rejectsNonPositiveQuantity() {
        assertThrows(IllegalArgumentException.class, () -> event(EventType.ORDER_CREATED, "1.00", 0));
        assertThrows(IllegalArgumentException.class, () -> event(EventType.ORDER_CREATED, "1.00", -3));
    }

    @Test
    @DisplayName("negative amounts are rejected")
    void rejectsNegativeAmount() {
        assertThrows(IllegalArgumentException.class, () -> event(EventType.ORDER_CREATED, "-0.01", 1));
    }

    @Test
    @DisplayName("blank orderId is rejected")
    void rejectsBlankOrderId() {
        assertThrows(IllegalArgumentException.class, () -> new OrderEvent(
                "  ", "u-1", "p-1", 1, BigDecimal.ONE, "ELECTRONICS",
                EventType.ORDER_CREATED, TS, "AP_SOUTH"));
    }

    @Test
    @DisplayName("null required fields are rejected")
    void rejectsNulls() {
        assertThrows(NullPointerException.class, () -> new OrderEvent(
                null, "u-1", "p-1", 1, BigDecimal.ONE, "ELECTRONICS",
                EventType.ORDER_CREATED, TS, "AP_SOUTH"));
        assertThrows(NullPointerException.class, () -> new OrderEvent(
                "o-1", "u-1", "p-1", 1, null, "ELECTRONICS",
                EventType.ORDER_CREATED, TS, "AP_SOUTH"));
        assertThrows(NullPointerException.class, () -> new OrderEvent(
                "o-1", "u-1", "p-1", 1, BigDecimal.ONE, "ELECTRONICS",
                EventType.ORDER_CREATED, null, "AP_SOUTH"));
    }

    @Test
    @DisplayName("partition key is the order id so per-order events stay ordered")
    void partitionKeyIsOrderId() {
        assertEquals("o-1", event(EventType.ORDER_CREATED, "1.00", 1).partitionKey());
    }

    @Test
    @DisplayName("events differing only by type are not equal")
    void distinctTypesAreNotEqual() {
        assertNotEquals(
                event(EventType.ORDER_CREATED, "1.00", 1),
                event(EventType.ORDER_SHIPPED, "1.00", 1));
    }
}
