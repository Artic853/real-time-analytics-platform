package com.analytics.common;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventTypeTest {

    @Test
    @DisplayName("all six contract event types exist with exact wire names")
    void contractIsComplete() {
        assertEquals(6, EventType.values().length);
        assertEquals("ORDER_CREATED", EventType.ORDER_CREATED.toWire());
        assertEquals("PAYMENT_COMPLETED", EventType.PAYMENT_COMPLETED.toWire());
        assertEquals("ORDER_SHIPPED", EventType.ORDER_SHIPPED.toWire());
        assertEquals("ORDER_CANCELLED", EventType.ORDER_CANCELLED.toWire());
        assertEquals("PRODUCT_VIEWED", EventType.PRODUCT_VIEWED.toWire());
        assertEquals("CART_ADDED", EventType.CART_ADDED.toWire());
    }

    @Test
    @DisplayName("only ORDER_CREATED is revenue bearing, so revenue is never double counted")
    void onlyOrderCreatedIsRevenueBearing() {
        assertTrue(EventType.ORDER_CREATED.isRevenueBearing());
        assertFalse(EventType.PAYMENT_COMPLETED.isRevenueBearing());
        assertFalse(EventType.ORDER_SHIPPED.isRevenueBearing());
        assertFalse(EventType.ORDER_CANCELLED.isRevenueBearing());
        assertFalse(EventType.PRODUCT_VIEWED.isRevenueBearing());
        assertFalse(EventType.CART_ADDED.isRevenueBearing());
    }

    @Test
    @DisplayName("browsing funnel events are not order lifecycle events")
    void orderLifecycleClassification() {
        assertTrue(EventType.ORDER_CREATED.isOrderLifecycle());
        assertTrue(EventType.PAYMENT_COMPLETED.isOrderLifecycle());
        assertTrue(EventType.ORDER_SHIPPED.isOrderLifecycle());
        assertTrue(EventType.ORDER_CANCELLED.isOrderLifecycle());
        assertFalse(EventType.PRODUCT_VIEWED.isOrderLifecycle());
        assertFalse(EventType.CART_ADDED.isOrderLifecycle());
    }

    @Test
    @DisplayName("round trips through the wire representation")
    void roundTrip() {
        for (EventType type : EventType.values()) {
            assertEquals(type, EventType.fromWire(type.toWire()));
        }
    }

    @Test
    @DisplayName("parsing tolerates case and surrounding whitespace")
    void parsingIsLenientAboutCaseAndWhitespace() {
        assertEquals(EventType.ORDER_CREATED, EventType.fromWire("order_created"));
        assertEquals(EventType.ORDER_CREATED, EventType.fromWire("  ORDER_CREATED  "));
        assertEquals(EventType.CART_ADDED, EventType.fromWire("Cart_Added"));
    }

    @Test
    @DisplayName("an unknown event type fails loudly rather than being silently bucketed")
    void unknownTypeThrows() {
        assertThrows(IllegalArgumentException.class, () -> EventType.fromWire("ORDER_REFUNDED"));
        assertThrows(IllegalArgumentException.class, () -> EventType.fromWire(""));
        assertThrows(IllegalArgumentException.class, () -> EventType.fromWire("   "));
        assertThrows(IllegalArgumentException.class, () -> EventType.fromWire(null));
    }
}
