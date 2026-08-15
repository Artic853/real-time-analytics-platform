package com.analytics.streaming;

import java.io.Serializable;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;

/**
 * One anomaly, as raised by {@link AlertDetector}.
 *
 * <p>Carries the evidence, not just the verdict: the observed value, the baseline it was scored
 * against, how many samples that baseline had and the resulting z-score. An alert that says only
 * "ELECTRONICS is anomalous" cannot be triaged; one that says "revenue 61,240 against a baseline
 * of 5,120 +/- 780 over 30 windows, z = 71.9" can be, and can also be argued with.
 *
 * <p>Pure JDK by design, like the detector that produces it.
 *
 * @param dimension       the aggregate's dimension, e.g. {@code CATEGORY}
 * @param dimensionValue  the slice, e.g. {@code ELECTRONICS}
 * @param metric          which measure fired, e.g. {@code revenue} or {@code orderCount}
 * @param windowStart     start of the event-time window that was scored
 * @param observedValue   the value of {@code metric} in that window
 * @param baselineMean    mean of the baseline windows
 * @param baselineStdDev  sample standard deviation of the baseline windows
 * @param zScore          signed z-score; positive is a spike, negative is a drop
 * @param baselineSamples how many windows the baseline was computed from
 * @param severity        which rung of the ladder was reached
 * @param direction       spike or drop
 */
public record Alert(
        String dimension,
        String dimensionValue,
        String metric,
        Instant windowStart,
        double observedValue,
        double baselineMean,
        double baselineStdDev,
        double zScore,
        int baselineSamples,
        AlertSeverity severity,
        Alert.Direction direction) implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Which way the metric moved. */
    public enum Direction {

        /** The metric jumped above its baseline. */
        SPIKE,

        /** The metric collapsed below its baseline. A drop is an incident too: a checkout that
         *  has stopped taking orders looks exactly like this. */
        DROP
    }

    /** Validates the alert. */
    public Alert {
        Objects.requireNonNull(dimension, "dimension must not be null");
        Objects.requireNonNull(dimensionValue, "dimensionValue must not be null");
        Objects.requireNonNull(metric, "metric must not be null");
        Objects.requireNonNull(windowStart, "windowStart must not be null");
        Objects.requireNonNull(severity, "severity must not be null");
        Objects.requireNonNull(direction, "direction must not be null");
        if (baselineSamples < 0) {
            throw new IllegalArgumentException("baselineSamples must not be negative, got " + baselineSamples);
        }
    }

    /**
     * The key identifying the aggregate this alert is about.
     *
     * <p>Same shape as the detector's internal key, so an alert can be matched back to the metric
     * row it came from without re-deriving anything.
     *
     * @return {@code dimension|dimensionValue|metric}
     */
    public String key() {
        return AlertDetector.key(dimension, dimensionValue, metric);
    }

    /**
     * The Redis key of the aggregate this alert is about.
     *
     * <p>Built through {@link com.analytics.common.Metrics#redisKey(String, String, Instant)} so
     * that the alert can be matched to the exact cached aggregate it refers to: the contract has
     * one {@code anomaly} boolean per aggregate, not one per measure, so a spike in either
     * revenue or volume flags the same key.
     *
     * @return the Redis key of the flagged aggregate
     */
    public String redisKey() {
        return com.analytics.common.Metrics.redisKey(dimension, dimensionValue, windowStart);
    }

    /**
     * A single line suitable for a log or a chat notification.
     *
     * @return the human readable description
     */
    public String describe() {
        return String.format(Locale.ROOT,
                "[%s] %s %s=%s in %s at %s: observed %.2f vs baseline %.2f +/- %.2f over %d windows (z=%.2f)",
                severity, direction, dimension, dimensionValue, metric, windowStart,
                observedValue, baselineMean, baselineStdDev, baselineSamples, zScore);
    }
}
