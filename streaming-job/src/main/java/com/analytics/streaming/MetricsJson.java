package com.analytics.streaming;

import com.analytics.common.Metrics;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Objects;

/**
 * Serialises {@link Metrics} to the exact JSON documented in {@code docs/EVENT_SCHEMA.md}.
 *
 * <h2>Why this is hand written instead of Jackson</h2>
 * The Spark runtime brings Jackson 2 and the Spring Boot API uses Jackson 3, which is the whole
 * reason {@code common} carries no annotations. Adding a Jackson dependency to the streaming job
 * would mean either shading a second Jackson into the uber-jar next to the one Spark already
 * loads, or binding to whatever version the cluster happens to ship. Both are avoidable for what
 * is, in the end, ten scalar fields in a flat object.
 *
 * <p>The concrete risks this closes:
 * <ul>
 *   <li>{@code totalRevenue} is written from {@link java.math.BigDecimal#toPlainString()}, so it
 *       is emitted as an unquoted JSON number at scale 2. A default Jackson mapper configured
 *       carelessly would write it as a quoted string or, worse, round-trip it through a double
 *       and produce {@code 62431.549999999996}.</li>
 *   <li>Timestamps use the fixed-width {@code yyyy-MM-dd'T'HH:mm:ss.SSS'Z'} form the contract
 *       mandates, which is the same format {@code OrderEventJson} writes on the producing side.
 *       {@link DateTimeFormatter#ISO_INSTANT} emits a variable number of fractional digits and
 *       drops them entirely on a whole second, so a window boundary at exactly 10:15:00 would
 *       serialise differently from one at 10:15:00.123.</li>
 * </ul>
 *
 * <p>{@code averageOrderValue} is intentionally absent: the contract says it is derived by the
 * reader from {@code totalRevenue} and {@code orderCount}, never transmitted, so that the three
 * numbers cannot disagree.
 *
 * <p>No Spark, Kafka or Redis imports, so the exact byte-for-byte output is unit testable here.
 */
public final class MetricsJson {

    /** The fixed-width timestamp format the contract requires, always UTC. */
    public static final DateTimeFormatter TIMESTAMP_FORMAT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    private MetricsJson() {
    }

    /**
     * Serialises one aggregate.
     *
     * @param metrics the aggregate
     * @return its JSON encoding, exactly as documented in {@code docs/EVENT_SCHEMA.md}
     */
    public static String toJson(Metrics metrics) {
        Objects.requireNonNull(metrics, "metrics must not be null");

        StringBuilder sb = new StringBuilder(320);
        sb.append('{');
        appendString(sb, "windowStart", format(metrics.windowStart())).append(',');
        appendString(sb, "windowEnd", format(metrics.windowEnd())).append(',');
        appendString(sb, "dimension", metrics.dimension()).append(',');
        appendString(sb, "dimensionValue", metrics.dimensionValue()).append(',');
        appendRaw(sb, "eventCount", Long.toString(metrics.eventCount())).append(',');
        appendRaw(sb, "orderCount", Long.toString(metrics.orderCount())).append(',');
        // toPlainString, never toString: BigDecimal.toString can emit scientific notation
        // (1E+3) for some values, which is valid JSON but not what the contract shows and not
        // what a naive reader expects.
        appendRaw(sb, "totalRevenue", metrics.totalRevenue().toPlainString()).append(',');
        appendRaw(sb, "uniqueUsers", Long.toString(metrics.uniqueUsers())).append(',');
        appendRaw(sb, "anomaly", Boolean.toString(metrics.anomaly())).append(',');
        appendString(sb, "generatedAt", format(metrics.generatedAt()));
        sb.append('}');
        return sb.toString();
    }

    /**
     * Formats an instant in the contract's fixed-width UTC format.
     *
     * @param instant the instant
     * @return the formatted timestamp
     */
    public static String format(Instant instant) {
        return TIMESTAMP_FORMAT.format(Objects.requireNonNull(instant, "instant must not be null"));
    }

    private static StringBuilder appendString(StringBuilder sb, String name, String value) {
        sb.append('"').append(name).append("\":\"");
        escape(sb, value);
        return sb.append('"');
    }

    private static StringBuilder appendRaw(StringBuilder sb, String name, String literal) {
        return sb.append('"').append(name).append("\":").append(literal);
    }

    /**
     * Escapes a string for inclusion in a JSON string literal.
     *
     * <p>The dimension values this job emits are drawn from a closed enumeration and contain
     * nothing that needs escaping. That is exactly why this exists: the day somebody adds a
     * free-text dimension, the failure mode without escaping is not an exception, it is a Redis
     * value that silently stops being parseable JSON.
     */
    static void escape(StringBuilder sb, String value) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
    }
}
