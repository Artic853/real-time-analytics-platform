package com.analytics.api.support;

import com.analytics.common.Metrics;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * The parsed form of a {@code metrics:} Redis key.
 *
 * <h2>Why this class exists</h2>
 * {@code docs/EVENT_SCHEMA.md} fixes the key layout as
 * {@code metrics:{dimension}:{dimensionValue}:{windowStartEpochMillis}} and says that both sides
 * must build it through {@link Metrics#redisKey(String, String, Instant)}. The streaming job does
 * exactly that. This class is the other half: the API has to go the other way, from a key it found
 * with {@code SCAN} back to the triple that identifies the aggregate.
 *
 * <p>{@link #toRedisKey()} therefore delegates to {@link Metrics#redisKey(String, String, Instant)}
 * rather than formatting a string locally, so a change to the layout in {@code common} cannot leave
 * the reader and the writer disagreeing silently. {@code MetricKeyContractTest} asserts the
 * round-trip in both directions against the real {@code common} implementation.
 *
 * <h2>Parsing from the right, not the left</h2>
 * The dimension values in the contract ({@code ELECTRONICS}, {@code AP_SOUTH}, {@code GLOBAL})
 * contain no colons, so a naive {@code split(":")} works today. It is parsed from the right anyway:
 * the prefix and the trailing epoch-millis are fixed, so everything between them is the value, and
 * a future dimension value containing a colon degrades to a correct parse instead of a silently
 * truncated one.
 *
 * @param dimension      {@code GLOBAL}, {@code CATEGORY} or {@code REGION}
 * @param dimensionValue the slice value; {@code GLOBAL} when the dimension is {@code GLOBAL}
 * @param windowStart    inclusive start of the event-time window
 */
public record MetricKey(String dimension, String dimensionValue, Instant windowStart)
        implements Comparable<MetricKey> {

    /** The namespace every metrics key lives under, including its trailing colon. */
    public static final String PREFIX = "metrics:";

    /** Validates the key components. */
    public MetricKey {
        Objects.requireNonNull(dimension, "dimension must not be null");
        Objects.requireNonNull(dimensionValue, "dimensionValue must not be null");
        Objects.requireNonNull(windowStart, "windowStart must not be null");
    }

    /**
     * Parses a Redis key produced by {@link Metrics#redisKey()}.
     *
     * <p>Returns empty rather than throwing for anything that does not match. A {@code SCAN} over a
     * shared Redis instance can turn up keys this API did not write — {@code stream:progress:*} is
     * written by the streaming job itself — and an unparseable key must be skipped, not turned into
     * a 500.
     *
     * @param key the raw Redis key
     * @return the parsed key, or empty if {@code key} is not a well-formed metrics key
     */
    public static Optional<MetricKey> parse(String key) {
        if (key == null || !key.startsWith(PREFIX)) {
            return Optional.empty();
        }
        int lastColon = key.lastIndexOf(':');
        if (lastColon < PREFIX.length()) {
            return Optional.empty();
        }
        int dimEnd = key.indexOf(':', PREFIX.length());
        if (dimEnd < 0 || dimEnd >= lastColon) {
            return Optional.empty();
        }
        String dimension = key.substring(PREFIX.length(), dimEnd);
        String value = key.substring(dimEnd + 1, lastColon);
        if (dimension.isEmpty() || value.isEmpty()) {
            return Optional.empty();
        }
        long millis;
        try {
            millis = Long.parseLong(key.substring(lastColon + 1));
        } catch (NumberFormatException e) {
            return Optional.empty();
        }
        if (millis < 0L) {
            return Optional.empty();
        }
        return Optional.of(new MetricKey(dimension, value, Instant.ofEpochMilli(millis)));
    }

    /**
     * The canonical Redis key for this triple.
     *
     * @return the key, built by {@code common} so reader and writer cannot drift
     */
    public String toRedisKey() {
        return Metrics.redisKey(dimension, dimensionValue, windowStart);
    }

    /**
     * A {@code SCAN} glob matching every window of one dimension, or of one slice of it.
     *
     * <p>Glob metacharacters in {@code dimensionValue} are escaped, so a value containing
     * {@code *} or {@code ?} matches literally instead of widening the scan.
     *
     * @param dimension      the dimension to match; null or blank matches every dimension
     * @param dimensionValue the value to match; null or blank matches every value
     * @return the match pattern to hand to {@code SCAN}
     */
    public static String scanPattern(String dimension, String dimensionValue) {
        StringBuilder sb = new StringBuilder(PREFIX);
        sb.append(isBlank(dimension) ? "*" : escapeGlob(dimension)).append(':');
        sb.append(isBlank(dimensionValue) ? "*" : escapeGlob(dimensionValue)).append(":*");
        return sb.toString();
    }

    /**
     * Escapes the glob metacharacters Redis {@code SCAN MATCH} understands.
     *
     * @param raw the literal text to match
     * @return the same text, safe to embed in a match pattern
     */
    public static String escapeGlob(String raw) {
        StringBuilder sb = new StringBuilder(raw.length() + 4);
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if (c == '*' || c == '?' || c == '[' || c == ']' || c == '\\' || c == '^') {
                sb.append('\\');
            }
            sb.append(c);
        }
        return sb.toString();
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    /** Orders by window, then dimension, then value: oldest window first. */
    @Override
    public int compareTo(MetricKey other) {
        int byWindow = windowStart.compareTo(other.windowStart);
        if (byWindow != 0) {
            return byWindow;
        }
        int byDimension = dimension.compareTo(other.dimension);
        return byDimension != 0 ? byDimension : dimensionValue.compareTo(other.dimensionValue);
    }
}
