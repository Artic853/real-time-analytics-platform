package com.analytics.common;

import java.io.Serializable;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.Objects;

/**
 * One windowed aggregate produced by the Spark Structured Streaming job, cached in Redis and
 * served by the API.
 *
 * <p>A {@code Metrics} row is uniquely identified by the triple
 * ({@link #windowStart}, {@link #dimension}, {@link #dimensionValue}). That triple is what the
 * streaming job groups by and what the Redis key is built from, so it must stay stable.
 *
 * <p>Like {@link OrderEvent} this record carries no serialization annotations; see
 * {@code common/pom.xml} for why. Its JSON encoding is documented in
 * {@code docs/EVENT_SCHEMA.md}.
 *
 * @param windowStart     inclusive start of the tumbling/sliding event-time window, UTC
 * @param windowEnd       exclusive end of the window, UTC; must be strictly after windowStart
 * @param dimension       what the aggregate is sliced by, e.g. {@code CATEGORY} or {@code REGION}.
 *                        Use {@link #DIMENSION_GLOBAL} for the un-sliced total
 * @param dimensionValue  the value of that slice, e.g. {@code ELECTRONICS}. For
 *                        {@link #DIMENSION_GLOBAL} this is {@link #DIMENSION_GLOBAL} as well
 * @param eventCount      total events observed in the window, all types
 * @param orderCount      number of revenue-bearing order events in the window
 * @param totalRevenue    summed {@link OrderEvent#revenueContribution()}, scale 2, non-negative
 * @param uniqueUsers     approximate distinct acting users in the window; approximate because the
 *                        streaming job uses a sketch rather than exact distinct counting
 * @param anomaly         true if the anomaly detector flagged this window as an outlier
 * @param generatedAt     processing time at which this aggregate was emitted; used to reason about
 *                        staleness of the Redis cache, and deliberately distinct from the event
 *                        time carried by windowStart/windowEnd
 */
public record Metrics(
        Instant windowStart,
        Instant windowEnd,
        String dimension,
        String dimensionValue,
        long eventCount,
        long orderCount,
        BigDecimal totalRevenue,
        long uniqueUsers,
        boolean anomaly,
        Instant generatedAt) implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Dimension name for the un-sliced, platform-wide aggregate. */
    public static final String DIMENSION_GLOBAL = "GLOBAL";

    /** Dimension name for a per-category aggregate. */
    public static final String DIMENSION_CATEGORY = "CATEGORY";

    /** Dimension name for a per-region aggregate. */
    public static final String DIMENSION_REGION = "REGION";

    /** Validates the aggregate and normalises the revenue scale. */
    public Metrics {
        Objects.requireNonNull(windowStart, "windowStart must not be null");
        Objects.requireNonNull(windowEnd, "windowEnd must not be null");
        Objects.requireNonNull(dimension, "dimension must not be null");
        Objects.requireNonNull(dimensionValue, "dimensionValue must not be null");
        Objects.requireNonNull(totalRevenue, "totalRevenue must not be null");
        Objects.requireNonNull(generatedAt, "generatedAt must not be null");

        if (!windowEnd.isAfter(windowStart)) {
            throw new IllegalArgumentException(
                    "windowEnd (" + windowEnd + ") must be strictly after windowStart (" + windowStart + ")");
        }
        if (eventCount < 0) {
            throw new IllegalArgumentException("eventCount must not be negative, got " + eventCount);
        }
        if (orderCount < 0) {
            throw new IllegalArgumentException("orderCount must not be negative, got " + orderCount);
        }
        if (orderCount > eventCount) {
            throw new IllegalArgumentException(
                    "orderCount (" + orderCount + ") must not exceed eventCount (" + eventCount + ")");
        }
        if (uniqueUsers < 0) {
            throw new IllegalArgumentException("uniqueUsers must not be negative, got " + uniqueUsers);
        }
        if (totalRevenue.signum() < 0) {
            throw new IllegalArgumentException("totalRevenue must not be negative, got " + totalRevenue);
        }

        totalRevenue = totalRevenue.setScale(OrderEvent.MONEY_SCALE, RoundingMode.HALF_UP);
    }

    /**
     * Average order value for the window.
     *
     * <p>Derived rather than stored, so it can never disagree with
     * {@link #totalRevenue} and {@link #orderCount}. Returns zero when there were no orders,
     * rather than throwing or returning NaN, because a window with no orders is normal and the
     * dashboard must render it.
     *
     * @return totalRevenue / orderCount at scale 2, or zero when orderCount is 0
     */
    public BigDecimal averageOrderValue() {
        if (orderCount == 0) {
            return BigDecimal.ZERO.setScale(OrderEvent.MONEY_SCALE, RoundingMode.UNNECESSARY);
        }
        return totalRevenue.divide(BigDecimal.valueOf(orderCount), OrderEvent.MONEY_SCALE, RoundingMode.HALF_UP);
    }

    /**
     * Duration of the window in seconds.
     *
     * @return the window length in whole seconds
     */
    public long windowSeconds() {
        return java.time.Duration.between(windowStart, windowEnd).toSeconds();
    }

    /**
     * The canonical Redis key for this aggregate.
     *
     * <p>Defined here so the streaming job (writer) and the API (reader) cannot disagree about the
     * key layout. Format: {@code metrics:{dimension}:{dimensionValue}:{windowStartEpochMillis}}.
     *
     * @return the Redis key
     */
    public String redisKey() {
        return redisKey(dimension, dimensionValue, windowStart);
    }

    /**
     * Builds the canonical Redis key for an aggregate, without needing an instance.
     *
     * @param dimension      the dimension name
     * @param dimensionValue the dimension value
     * @param windowStart    the window start instant
     * @return the Redis key
     */
    public static String redisKey(String dimension, String dimensionValue, Instant windowStart) {
        Objects.requireNonNull(dimension, "dimension must not be null");
        Objects.requireNonNull(dimensionValue, "dimensionValue must not be null");
        Objects.requireNonNull(windowStart, "windowStart must not be null");
        return "metrics:" + dimension + ":" + dimensionValue + ":" + windowStart.toEpochMilli();
    }
}
