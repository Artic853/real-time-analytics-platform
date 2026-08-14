package com.analytics.producer;

import com.analytics.common.EventType;
import com.analytics.common.OrderEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Locks down the JSON wire format described in {@code docs/EVENT_SCHEMA.md}.
 *
 * <p>These assertions are intentionally literal. Three independent components parse this format,
 * so a change here is a breaking change and should have to be made deliberately.
 */
class OrderEventJsonTest {

    private static final ObjectMapper RAW = new ObjectMapper();

    private final OrderEventJson json = new OrderEventJson();

    private static OrderEvent sample() {
        return new OrderEvent(
                "o-123", "u-000042", "p-0007", 3, new BigDecimal("149.99"),
                "ELECTRONICS", EventType.ORDER_CREATED,
                Instant.parse("2026-08-14T10:15:30.123Z"), "AP_SOUTH");
    }

    @Test
    @DisplayName("emits exactly the nine contract fields with the documented names")
    void fieldNamesAndCount() throws Exception {
        JsonNode node = RAW.readTree(json.toJson(sample()));

        assertEquals(9, node.size(), "the contract has exactly nine fields");
        for (String field : new String[]{"orderId", "userId", "productId", "quantity", "amount",
                "category", "eventType", "timestamp", "region"}) {
            assertTrue(node.has(field), "missing contract field " + field);
        }
    }

    @Test
    @DisplayName("amount is a JSON number at scale 2, not a string and not a float")
    void amountIsNumberWithScaleTwo() throws Exception {
        JsonNode node = RAW.readTree(json.toJson(sample()));

        assertTrue(node.get("amount").isNumber(), "amount must be a JSON number");
        assertEquals(new BigDecimal("149.99"), node.get("amount").decimalValue());
        assertTrue(json.toJson(sample()).contains("149.99"));
    }

    @Test
    @DisplayName("quantity is a JSON integer")
    void quantityIsInteger() throws Exception {
        assertTrue(RAW.readTree(json.toJson(sample())).get("quantity").isInt());
    }

    @Test
    @DisplayName("timestamp is ISO-8601 UTC with exactly three fractional digits")
    void timestampFormatIsFixedWidth() throws Exception {
        JsonNode node = RAW.readTree(json.toJson(sample()));
        assertEquals("2026-08-14T10:15:30.123Z", node.get("timestamp").asText());
    }

    @Test
    @DisplayName("a whole-second timestamp still carries three fractional digits")
    void wholeSecondStillHasMillis() throws Exception {
        OrderEvent e = new OrderEvent("o-1", "u-1", "p-1", 1, BigDecimal.ONE, "BOOKS",
                EventType.ORDER_CREATED, Instant.parse("2026-08-14T10:15:00Z"), "EU_WEST");

        assertEquals("2026-08-14T10:15:00.000Z",
                RAW.readTree(json.toJson(e)).get("timestamp").asText(),
                "fixed width avoids each consumer having to handle a missing fraction");
    }

    @Test
    @DisplayName("sub-millisecond precision is truncated, not rounded up into the next second")
    void subMillisIsTruncated() throws Exception {
        OrderEvent e = new OrderEvent("o-1", "u-1", "p-1", 1, BigDecimal.ONE, "BOOKS",
                EventType.ORDER_CREATED, Instant.parse("2026-08-14T10:15:30.123999Z"), "EU_WEST");

        assertEquals("2026-08-14T10:15:30.123Z", RAW.readTree(json.toJson(e)).get("timestamp").asText());
    }

    @Test
    @DisplayName("eventType is the bare enum name")
    void eventTypeIsEnumName() throws Exception {
        assertEquals("ORDER_CREATED", RAW.readTree(json.toJson(sample())).get("eventType").asText());
    }

    @Test
    @DisplayName("round trips without losing anything")
    void roundTrip() {
        OrderEvent original = sample();
        assertEquals(original, json.fromJson(json.toJson(original)));
    }

    @Test
    @DisplayName("round trips every event type")
    void roundTripsAllEventTypes() {
        for (EventType type : EventType.values()) {
            OrderEvent e = new OrderEvent("o-1", "u-1", "p-1", 2, new BigDecimal("10.00"),
                    "FASHION", type, Instant.parse("2026-08-14T10:15:30.123Z"), "US_EAST");
            assertEquals(e, json.fromJson(json.toJson(e)));
        }
    }

    @Test
    @DisplayName("money precision survives the round trip exactly")
    void moneyPrecisionSurvives() {
        OrderEvent e = new OrderEvent("o-1", "u-1", "p-1", 1, new BigDecimal("12345678.91"),
                "ELECTRONICS", EventType.ORDER_CREATED,
                Instant.parse("2026-08-14T10:15:30.123Z"), "US_WEST");

        assertEquals(new BigDecimal("12345678.91"), json.fromJson(json.toJson(e)).amount());
    }

    @Test
    @DisplayName("a missing required field is rejected")
    void missingFieldRejected() {
        String missingAmount = """
                {"orderId":"o-1","userId":"u-1","productId":"p-1","quantity":1,
                 "category":"BOOKS","eventType":"ORDER_CREATED",
                 "timestamp":"2026-08-14T10:15:30.123Z","region":"EU_WEST"}""";

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> json.fromJson(missingAmount));
        assertTrue(e.getMessage().contains("amount"));
    }

    @Test
    @DisplayName("malformed JSON is rejected")
    void malformedJsonRejected() {
        assertThrows(IllegalArgumentException.class, () -> json.fromJson("{not json"));
        assertThrows(IllegalArgumentException.class, () -> json.fromJson("[]"));
    }

    @Test
    @DisplayName("an unknown eventType is rejected rather than silently bucketed")
    void unknownEventTypeRejected() {
        String unknown = """
                {"orderId":"o-1","userId":"u-1","productId":"p-1","quantity":1,"amount":1.00,
                 "category":"BOOKS","eventType":"ORDER_REFUNDED",
                 "timestamp":"2026-08-14T10:15:30.123Z","region":"EU_WEST"}""";

        assertThrows(IllegalArgumentException.class, () -> json.fromJson(unknown));
    }

    @Test
    @DisplayName("a non ISO-8601 timestamp is rejected with an actionable message")
    void badTimestampRejected() {
        String bad = """
                {"orderId":"o-1","userId":"u-1","productId":"p-1","quantity":1,"amount":1.00,
                 "category":"BOOKS","eventType":"ORDER_CREATED",
                 "timestamp":"14/08/2026 10:15:30","region":"EU_WEST"}""";

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> json.fromJson(bad));
        assertTrue(e.getMessage().contains("ISO-8601"));
    }

    @Test
    @DisplayName("generated events all survive a round trip")
    void generatedEventsRoundTrip() {
        EventGenerator generator = new EventGenerator(99L);
        for (int i = 0; i < 1_000; i++) {
            OrderEvent e = generator.next(Instant.parse("2026-08-14T10:15:30.123Z"), null, 1.0);
            assertEquals(e, json.fromJson(json.toJson(e)));
        }
    }
}
