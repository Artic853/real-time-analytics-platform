package com.analytics.common;

/**
 * The kinds of event that flow through the {@code ecommerce.events} Kafka topic.
 *
 * <p>The enum constant name is exactly the string that appears on the wire; see
 * {@code docs/EVENT_SCHEMA.md}. Do not rename a constant without versioning the topic,
 * because the Spark job and the API both parse this by name.
 */
public enum EventType {

    /** A new order was placed. Revenue-bearing. */
    ORDER_CREATED(true),

    /** Payment for an existing order settled. Not revenue-bearing: it would double count. */
    PAYMENT_COMPLETED(false),

    /** The order left the warehouse. */
    ORDER_SHIPPED(false),

    /** The order was cancelled. Revenue previously counted for it should be reversed downstream. */
    ORDER_CANCELLED(false),

    /** A product detail page was viewed. Carries no money. */
    PRODUCT_VIEWED(false),

    /** A product was added to a cart. Carries no money. */
    CART_ADDED(false);

    private final boolean revenueBearing;

    EventType(boolean revenueBearing) {
        this.revenueBearing = revenueBearing;
    }

    /**
     * Whether the {@code amount} of an event of this type should be summed into gross revenue.
     *
     * <p>Only {@link #ORDER_CREATED} is revenue-bearing. {@link #PAYMENT_COMPLETED} repeats the
     * amount of an order that was already counted, so including it would double every sale.
     * {@link #ORDER_CANCELLED} is handled as a separate reversal metric rather than a negative
     * addition, so it is not revenue-bearing either.
     *
     * @return true if this event contributes positively to gross revenue
     */
    public boolean isRevenueBearing() {
        return revenueBearing;
    }

    /**
     * Whether this event belongs to the order lifecycle rather than the browsing funnel.
     *
     * @return true for order lifecycle events, false for {@link #PRODUCT_VIEWED} and
     *         {@link #CART_ADDED}
     */
    public boolean isOrderLifecycle() {
        return this != PRODUCT_VIEWED && this != CART_ADDED;
    }

    /**
     * Parses the wire representation of an event type.
     *
     * <p>Accepts the exact constant name and is tolerant of surrounding whitespace and of
     * lower/mixed case, because three independent producers write this field. It is deliberately
     * NOT tolerant of unknown values: an unrecognised event type is a contract violation and must
     * fail loudly rather than be silently bucketed.
     *
     * @param wire the raw string from the JSON payload
     * @return the matching event type
     * @throws IllegalArgumentException if {@code wire} is null, blank, or not a known type
     */
    public static EventType fromWire(String wire) {
        if (wire == null) {
            throw new IllegalArgumentException("eventType must not be null");
        }
        String normalised = wire.trim();
        if (normalised.isEmpty()) {
            throw new IllegalArgumentException("eventType must not be blank");
        }
        try {
            return EventType.valueOf(normalised.toUpperCase(java.util.Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Unknown eventType: '" + wire + "'", e);
        }
    }

    /**
     * The canonical wire representation of this event type.
     *
     * @return the constant name, which is what appears in JSON
     */
    public String toWire() {
        return name();
    }
}
