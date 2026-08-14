package com.analytics.common;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;

/**
 * A single e-commerce event as published to the {@code ecommerce.events} Kafka topic.
 *
 * <p>This is the central contract of the platform. The producer writes it, the Spark Structured
 * Streaming job reads it, and the API serves aggregates derived from it. The authoritative
 * description of the JSON encoding lives in {@code docs/EVENT_SCHEMA.md}; this record is the
 * in-memory form only and carries no serialization annotations on purpose (see the comment in
 * {@code common/pom.xml}).
 *
 * <p><b>Money is {@link BigDecimal}, never {@code double}.</b> Binary floating point cannot
 * represent most decimal currency values exactly, so summing millions of {@code double} amounts
 * accumulates error and produces revenue figures that do not reconcile. Consumers must bind the
 * JSON {@code amount} field straight to {@code BigDecimal} (Jackson: enable
 * {@code USE_BIG_DECIMAL_FOR_FLOATS}; Spark: use {@code DecimalType(12, 2)}), never via
 * {@code double}.
 *
 * <p>{@link Serializable} is implemented because Spark serialises instances of this type when it
 * ships closures and shuffles data between executors.
 *
 * @param orderId     unique id of the order this event concerns; also the Kafka message key, so
 *                    that all events for one order land on the same partition and stay ordered
 * @param userId      id of the acting user
 * @param productId   id of the product involved
 * @param quantity    number of units; strictly positive
 * @param amount      monetary value in the platform's single currency, scale 2, non-negative.
 *                    For non-revenue events such as {@code PRODUCT_VIEWED} this is
 *                    {@link BigDecimal#ZERO}
 * @param category    product category, upper snake case, e.g. {@code ELECTRONICS}
 * @param eventType   what happened
 * @param timestamp   the instant the event occurred, in UTC; this is the event time that the
 *                    Spark job windows on, not the time the record was ingested
 * @param region      geographic region code, e.g. {@code AP_SOUTH}
 */
public record OrderEvent(
        String orderId,
        String userId,
        String productId,
        int quantity,
        BigDecimal amount,
        String category,
        EventType eventType,
        Instant timestamp,
        String region) implements Serializable {

    private static final long serialVersionUID = 1L;

    /** The scale every monetary amount is normalised to. */
    public static final int MONEY_SCALE = 2;

    /**
     * Validates and normalises the event.
     *
     * <p>Amounts are rescaled to {@link #MONEY_SCALE} so that two events with the same economic
     * value are also {@code equals()} to each other. Without this, {@code 10.5} and {@code 10.50}
     * would be distinct {@link BigDecimal}s and would break equality-based tests and
     * deduplication.
     */
    public OrderEvent {
        Objects.requireNonNull(orderId, "orderId must not be null");
        Objects.requireNonNull(userId, "userId must not be null");
        Objects.requireNonNull(productId, "productId must not be null");
        Objects.requireNonNull(amount, "amount must not be null");
        Objects.requireNonNull(category, "category must not be null");
        Objects.requireNonNull(eventType, "eventType must not be null");
        Objects.requireNonNull(timestamp, "timestamp must not be null");
        Objects.requireNonNull(region, "region must not be null");

        if (orderId.isBlank()) {
            throw new IllegalArgumentException("orderId must not be blank");
        }
        if (quantity <= 0) {
            throw new IllegalArgumentException("quantity must be positive, got " + quantity);
        }
        if (amount.signum() < 0) {
            throw new IllegalArgumentException("amount must not be negative, got " + amount);
        }

        amount = amount.setScale(MONEY_SCALE, java.math.RoundingMode.HALF_UP);
    }

    /**
     * The revenue this event contributes to a gross revenue aggregate.
     *
     * <p>Centralised here so that the streaming job and any batch reconciliation job cannot drift
     * apart on the question of which events count as revenue.
     *
     * @return {@link #amount} for revenue-bearing event types, otherwise {@link BigDecimal#ZERO}
     * @see EventType#isRevenueBearing()
     */
    public BigDecimal revenueContribution() {
        return eventType.isRevenueBearing()
                ? amount
                : BigDecimal.ZERO.setScale(MONEY_SCALE, java.math.RoundingMode.UNNECESSARY);
    }

    /**
     * The Kafka message key to publish this event under.
     *
     * @return {@link #orderId}, so that per-order events stay in partition order
     */
    public String partitionKey() {
        return orderId;
    }
}
