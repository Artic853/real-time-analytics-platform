package com.analytics.producer;

import com.analytics.common.EventType;
import com.analytics.common.OrderEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Objects;

/**
 * Binds {@link OrderEvent} to and from the JSON wire format defined in
 * {@code docs/EVENT_SCHEMA.md}.
 *
 * <p>The mapping is written explicitly against the Jackson tree API rather than relying on
 * reflective record binding. That is a deliberate choice: {@code common} carries no Jackson
 * annotations by design, so there is nowhere to express "amount is a number with scale 2" or
 * "timestamp is ISO-8601 with exactly three fractional digits". Doing it here keeps the wire
 * format pinned down in one readable place, and makes it testable without a broker.
 *
 * <p>Timestamps are always written with exactly three fractional-second digits and a literal
 * {@code Z}. {@link DateTimeFormatter#ISO_INSTANT} would emit a variable number of digits and drop
 * the fraction entirely on a whole second, which produces a wire format that three independent
 * consumers then have to each handle correctly. A fixed width avoids that entire class of bug.
 *
 * <p>Instances are immutable and thread safe; {@link ObjectMapper} is thread safe once configured.
 */
public final class OrderEventJson {

    /** The exact timestamp format written to the wire, always UTC. */
    public static final DateTimeFormatter TIMESTAMP_FORMAT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    private final ObjectMapper mapper;

    /** Creates a mapper with the configuration this wire format requires. */
    public OrderEventJson() {
        this.mapper = new ObjectMapper();
    }

    /**
     * Serialises an event to its JSON wire representation.
     *
     * @param event the event
     * @return a compact JSON object string
     * @throws IllegalArgumentException if the event cannot be serialised
     */
    public String toJson(OrderEvent event) {
        Objects.requireNonNull(event, "event must not be null");

        ObjectNode node = mapper.createObjectNode();
        node.put("orderId", event.orderId());
        node.put("userId", event.userId());
        node.put("productId", event.productId());
        node.put("quantity", event.quantity());
        // Written as a JSON number at scale 2. Consumers must bind to BigDecimal, never double.
        node.put("amount", event.amount());
        node.put("category", event.category());
        node.put("eventType", event.eventType().toWire());
        node.put("timestamp", TIMESTAMP_FORMAT.format(event.timestamp()));
        node.put("region", event.region());

        try {
            return mapper.writeValueAsString(node);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Failed to serialise event " + event.orderId(), e);
        }
    }

    /**
     * Parses an event from its JSON wire representation.
     *
     * <p>Used by the integration tests to assert round-trip fidelity, and available to any
     * consumer that wants the Jackson 2 binding.
     *
     * @param json the JSON object string
     * @return the parsed event
     * @throws IllegalArgumentException if the payload is malformed or violates the schema
     */
    public OrderEvent fromJson(String json) {
        Objects.requireNonNull(json, "json must not be null");

        JsonNode node;
        try {
            node = mapper.readTree(json);
        } catch (IOException e) {
            throw new IllegalArgumentException("Payload is not valid JSON", e);
        }
        if (node == null || !node.isObject()) {
            throw new IllegalArgumentException("Payload is not a JSON object: " + json);
        }

        return new OrderEvent(
                text(node, "orderId"),
                text(node, "userId"),
                text(node, "productId"),
                required(node, "quantity").asInt(),
                // Parsed from the raw text so precision is preserved exactly and non-numeric
                // garbage throws. asDouble() would silently lose precision, and Jackson 2's
                // decimalValue() quietly returns ZERO for a non-numeric node.
                new BigDecimal(required(node, "amount").asText()),
                text(node, "category"),
                EventType.fromWire(text(node, "eventType")),
                parseTimestamp(text(node, "timestamp")),
                text(node, "region"));
    }

    private static Instant parseTimestamp(String raw) {
        try {
            return Instant.parse(raw);
        } catch (DateTimeException e) {
            throw new IllegalArgumentException(
                    "timestamp must be ISO-8601 UTC, e.g. 2026-08-14T10:15:30.123Z, got '" + raw + "'", e);
        }
    }

    private static JsonNode required(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || value.isNull()) {
            throw new IllegalArgumentException("Missing required field '" + field + "'");
        }
        return value;
    }

    private static String text(JsonNode node, String field) {
        return required(node, field).asText();
    }
}
