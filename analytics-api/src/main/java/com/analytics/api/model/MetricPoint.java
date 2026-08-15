package com.analytics.api.model;

import com.analytics.api.support.Json;
import com.analytics.common.Metrics;

import java.math.BigDecimal;

/**
 * One windowed aggregate, in the shape the dashboard consumes.
 *
 * <h2>Why timestamps are strings here</h2>
 * The fields mirror {@link Metrics}, with two deliberate differences.
 *
 * <p>First, instants are pre-formatted into the contract's fixed-width
 * {@code yyyy-MM-dd'T'HH:mm:ss.SSS'Z'}. Handing Jackson an {@code Instant} makes the wire format a
 * property of whichever JSON module happens to be configured — epoch seconds with a decimal
 * fraction by default, ISO-8601 with a variable-width fraction if the JavaTime module is on and
 * {@code WRITE_DATES_AS_TIMESTAMPS} is off. Formatting here means the API emits exactly what
 * {@code docs/EVENT_SCHEMA.md} specifies and what the streaming job wrote, with no configuration
 * required to keep it that way.
 *
 * <p>Second, {@code averageOrderValue} is present even though the contract says it is never
 * transmitted between the job and Redis. That rule exists so the stored value cannot drift from
 * {@code totalRevenue} and {@code orderCount}. Here it is computed by
 * {@link Metrics#averageOrderValue()} at serialisation time from those two fields, so it cannot
 * disagree with them, and the browser is spared reimplementing a rounding rule.
 *
 * @param windowStart       inclusive window start, fixed-width UTC
 * @param windowEnd         exclusive window end, fixed-width UTC
 * @param dimension         {@code GLOBAL}, {@code CATEGORY} or {@code REGION}
 * @param dimensionValue    the slice
 * @param eventCount        all events in the window
 * @param orderCount        revenue-bearing orders in the window
 * @param totalRevenue      summed revenue, scale 2
 * @param averageOrderValue derived from the two fields above
 * @param uniqueUsers       approximate distinct users, sketch based
 * @param anomaly           whether the streaming job's detector flagged this window
 * @param generatedAt       processing time the aggregate was emitted
 */
public record MetricPoint(
        String windowStart,
        String windowEnd,
        String dimension,
        String dimensionValue,
        long eventCount,
        long orderCount,
        BigDecimal totalRevenue,
        BigDecimal averageOrderValue,
        long uniqueUsers,
        boolean anomaly,
        String generatedAt) {

    /**
     * Projects a cached aggregate into the wire shape.
     *
     * @param m the aggregate read from Redis
     * @return the projection
     */
    public static MetricPoint of(Metrics m) {
        return new MetricPoint(
                Json.format(m.windowStart()),
                Json.format(m.windowEnd()),
                m.dimension(),
                m.dimensionValue(),
                m.eventCount(),
                m.orderCount(),
                m.totalRevenue(),
                m.averageOrderValue(),
                m.uniqueUsers(),
                m.anomaly(),
                Json.format(m.generatedAt()));
    }

    /**
     * The same projection, encoded by hand for the WebSocket path.
     *
     * @param m the aggregate
     * @return JSON text
     */
    public static String toJson(Metrics m) {
        return new Json()
                .time("windowStart", m.windowStart())
                .time("windowEnd", m.windowEnd())
                .str("dimension", m.dimension())
                .str("dimensionValue", m.dimensionValue())
                .num("eventCount", m.eventCount())
                .num("orderCount", m.orderCount())
                .num("totalRevenue", m.totalRevenue())
                .num("averageOrderValue", m.averageOrderValue())
                .num("uniqueUsers", m.uniqueUsers())
                .bool("anomaly", m.anomaly())
                .time("generatedAt", m.generatedAt())
                .end();
    }
}
