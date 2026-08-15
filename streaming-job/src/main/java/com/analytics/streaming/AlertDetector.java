package com.analytics.streaming;

import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Rolling z-score anomaly detector over windowed metrics.
 *
 * <p><b>This is an object with a constructor, not a bag of static methods.</b> The guide this
 * project is modelled on called its detector statically, which meant the baseline lived in static
 * state: impossible to configure per deployment, impossible to run two of (say one on revenue and
 * one on volume), impossible to reset between tests, and quietly shared across every test in a JVM
 * so that test order changed the results. Detection is inherently stateful, so the state belongs
 * to an instance that a caller owns and can throw away.
 *
 * <p><b>No Spark, Kafka or Redis imports.</b> That is a design constraint, not an accident. The
 * arithmetic below is the only part of this job whose correctness can be established without a
 * cluster, so it is kept in plain Java where it can be unit tested properly.
 *
 * <h2>How a window is scored</h2>
 * <ol>
 *   <li>Observations arrive keyed by (dimension, dimensionValue, metric) with the event-time
 *       window they belong to. In {@code Update} output mode the same window is re-emitted many
 *       times as more of its data arrives, each time with a larger value.</li>
 *   <li>A window is therefore <b>not scored while it is still open</b>. It is scored once a
 *       strictly later window is seen for that key, or once
 *       {@link #advanceTo(Instant)} declares it complete. Scoring partial windows would compare a
 *       three-second sliver of a window against a baseline of complete windows and fire on every
 *       single batch.</li>
 *   <li>The scored value is compared against the mean and sample standard deviation of the last
 *       {@code baselineWindows} <i>complete</i> windows for that key, excluding itself.</li>
 *   <li>Only after scoring does the value join the baseline. A baseline that already contains the
 *       candidate is biased toward it and understates the anomaly.</li>
 * </ol>
 *
 * <h2>Why a cooldown</h2>
 * A real demand spike lasts longer than one window, so a naive detector emits one alert per window
 * per key for the whole duration of the incident, and then more as the spike leaves the baseline.
 * The cooldown collapses that into one alert per key per incident. It is measured in <b>event
 * time</b>, not wall clock, so a replay from a checkpoint produces exactly the same alerts as the
 * original run did: wall-clock cooldowns make backfills emit a completely different alert stream
 * from the live run, which makes them useless for testing.
 *
 * <p>An escalation is exempt: if the same key reaches a strictly higher {@link AlertSeverity}
 * while suppressed, that alert is emitted. Suppressing an escalation is how a WARNING about a
 * small dip ends up hiding the CRITICAL five minutes later.
 *
 * <p>Not thread safe. One instance is owned by the driver-side {@code foreachBatch} callback,
 * which Spark runs single threaded per query.
 */
public final class AlertDetector implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Metric name for gross revenue in a window. */
    public static final String METRIC_REVENUE = "revenue";

    /** Metric name for the count of revenue-bearing orders in a window. */
    public static final String METRIC_ORDER_COUNT = "orderCount";

    /** Metric name for total events in a window. */
    public static final String METRIC_EVENT_COUNT = "eventCount";

    /**
     * Default floor on the baseline standard deviation, as a fraction of the baseline mean.
     *
     * <p>A perfectly flat baseline has zero variance, and dividing by it produces an infinite
     * z-score on any change whatsoever. Flooring the denominator at 2% of the mean states the
     * assumption explicitly: a metric that has never moved still has to move by a couple of
     * percent before "it moved" is interesting.
     */
    public static final double DEFAULT_RELATIVE_STDDEV_FLOOR = 0.02;

    private final int baselineWindows;
    private final int minSamples;
    private final double warningZ;
    private final double severeZ;
    private final double criticalZ;
    private final Duration cooldown;
    private final double relativeStdDevFloor;

    // Declared as HashMap rather than Map so the field's declared type is itself serializable:
    // an instance field typed as the Map interface trips javac's -Xlint:serial check.
    private final HashMap<String, KeyState> states = new HashMap<>();

    /**
     * Creates a detector.
     *
     * @param baselineWindows     how many recent complete windows form the baseline; must be positive
     * @param minSamples          how many baseline windows must exist before any alert can fire;
     *                            must be positive and no larger than {@code baselineWindows}
     * @param warningZ            |z| at which a {@link AlertSeverity#WARNING} fires
     * @param severeZ             |z| at which a {@link AlertSeverity#SEVERE} fires; must exceed
     *                            {@code warningZ}
     * @param criticalZ           |z| at which a {@link AlertSeverity#CRITICAL} fires; must exceed
     *                            {@code severeZ}
     * @param cooldown            minimum event-time gap between two alerts for the same key, unless
     *                            the severity escalates; may be {@link Duration#ZERO}
     * @param relativeStdDevFloor floor on the baseline standard deviation as a fraction of its mean
     */
    public AlertDetector(int baselineWindows,
                         int minSamples,
                         double warningZ,
                         double severeZ,
                         double criticalZ,
                         Duration cooldown,
                         double relativeStdDevFloor) {
        if (baselineWindows <= 0) {
            throw new IllegalArgumentException("baselineWindows must be positive, got " + baselineWindows);
        }
        if (minSamples <= 0) {
            throw new IllegalArgumentException("minSamples must be positive, got " + minSamples);
        }
        if (minSamples > baselineWindows) {
            throw new IllegalArgumentException("minSamples (" + minSamples
                    + ") must not exceed baselineWindows (" + baselineWindows + ")");
        }
        if (!(warningZ > 0)) {
            throw new IllegalArgumentException("warningZ must be positive, got " + warningZ);
        }
        if (!(severeZ > warningZ) || !(criticalZ > severeZ)) {
            throw new IllegalArgumentException("z thresholds must be strictly increasing, got warning="
                    + warningZ + " severe=" + severeZ + " critical=" + criticalZ);
        }
        if (!(relativeStdDevFloor >= 0)) {
            throw new IllegalArgumentException(
                    "relativeStdDevFloor must not be negative, got " + relativeStdDevFloor);
        }
        this.baselineWindows = baselineWindows;
        this.minSamples = minSamples;
        this.warningZ = warningZ;
        this.severeZ = severeZ;
        this.criticalZ = criticalZ;
        this.cooldown = Objects.requireNonNull(cooldown, "cooldown must not be null");
        this.relativeStdDevFloor = relativeStdDevFloor;
    }

    /**
     * Creates a detector from the job configuration.
     *
     * @param config the resolved configuration
     * @return a detector configured from it
     */
    public static AlertDetector fromConfig(JobConfig config) {
        Objects.requireNonNull(config, "config must not be null");
        return new AlertDetector(
                config.anomalyBaselineWindows(),
                config.anomalyMinSamples(),
                config.anomalyWarningZ(),
                config.anomalySevereZ(),
                config.anomalyCriticalZ(),
                Duration.ofMinutes(config.anomalyCooldownMinutes()),
                DEFAULT_RELATIVE_STDDEV_FLOOR);
    }

    /**
     * The key a (dimension, dimensionValue, metric) triple is tracked under.
     *
     * @param dimension      the dimension name
     * @param dimensionValue the dimension value
     * @param metric         the metric name
     * @return the tracking key
     */
    public static String key(String dimension, String dimensionValue, String metric) {
        return dimension + "|" + dimensionValue + "|" + metric;
    }

    /**
     * Records one observation of a metric for one event-time window.
     *
     * <p>Returns an alert only when this observation caused a <i>previous</i> window to be
     * finalised and that window scored above a threshold. See the class javadoc for why the
     * current window is never scored immediately.
     *
     * @param dimension      the dimension, e.g. {@code CATEGORY}
     * @param dimensionValue the slice, e.g. {@code ELECTRONICS}
     * @param metric         the metric name, e.g. {@link #METRIC_REVENUE}
     * @param windowStart    start of the event-time window this value belongs to
     * @param value          the value of the metric in that window so far; must be finite
     * @return an alert for the window that was just finalised, if it was anomalous
     */
    public Optional<Alert> observe(String dimension,
                                   String dimensionValue,
                                   String metric,
                                   Instant windowStart,
                                   double value) {
        Objects.requireNonNull(dimension, "dimension must not be null");
        Objects.requireNonNull(dimensionValue, "dimensionValue must not be null");
        Objects.requireNonNull(metric, "metric must not be null");
        Objects.requireNonNull(windowStart, "windowStart must not be null");
        if (!Double.isFinite(value)) {
            throw new IllegalArgumentException("value must be finite, got " + value);
        }

        String key = key(dimension, dimensionValue, metric);
        KeyState state = states.computeIfAbsent(key,
                k -> new KeyState(dimension, dimensionValue, metric, baselineWindows));

        // An update to a window that was already scored and folded into the baseline. Scoring it
        // again would emit a duplicate alert and count the same window twice in the baseline.
        if (state.lastFinalizedWindow != null && !windowStart.isAfter(state.lastFinalizedWindow)) {
            return Optional.empty();
        }

        if (state.openWindowStart == null || windowStart.equals(state.openWindowStart)) {
            // First sighting of this window, or a later update to it. Update mode re-emits a
            // window with a growing value, so the newest value for a window always supersedes.
            state.openWindowStart = windowStart;
            state.openValue = value;
            return Optional.empty();
        }

        if (windowStart.isBefore(state.openWindowStart)) {
            // Out of order: an older, still-unfinalised window. Rare, and folding it in would
            // reorder the baseline, so it is dropped rather than mis-attributed.
            return Optional.empty();
        }

        Alert alert = finalizeOpenWindow(state);
        state.openWindowStart = windowStart;
        state.openValue = value;
        return Optional.ofNullable(alert);
    }

    /**
     * Declares every open window that starts strictly before {@code cutoff} complete, and scores it.
     *
     * <p>Call this once per micro-batch with the newest window start seen anywhere in the batch.
     * Without it, a key that stops producing rows entirely is never finalised and never scored,
     * so the one failure mode most worth alerting on, "this category has stopped selling
     * altogether", would be the one the detector could not see.
     *
     * @param cutoff windows starting before this instant are treated as complete
     * @return the alerts raised, in no particular order
     */
    public List<Alert> advanceTo(Instant cutoff) {
        Objects.requireNonNull(cutoff, "cutoff must not be null");
        List<Alert> alerts = new ArrayList<>();
        for (KeyState state : states.values()) {
            if (state.openWindowStart != null && state.openWindowStart.isBefore(cutoff)) {
                Alert alert = finalizeOpenWindow(state);
                state.openWindowStart = null;
                state.openValue = 0.0;
                if (alert != null) {
                    alerts.add(alert);
                }
            }
        }
        return alerts;
    }

    /**
     * Drops keys whose last finalised window is older than a cutoff.
     *
     * <p>The dimension cardinality of this job is tiny (six categories, five regions, one global
     * slice, times three metrics), so this is belt and braces. It matters the moment somebody adds
     * a per-product or per-user dimension, at which point an unbounded map on the driver becomes
     * the thing that kills the job.
     *
     * @param cutoff keys not finalised at or after this instant are evicted
     * @return how many keys were evicted
     */
    public int evictIdleBefore(Instant cutoff) {
        Objects.requireNonNull(cutoff, "cutoff must not be null");
        int removed = 0;
        Iterator<Map.Entry<String, KeyState>> it = states.entrySet().iterator();
        while (it.hasNext()) {
            KeyState state = it.next().getValue();
            Instant latest = state.openWindowStart != null ? state.openWindowStart : state.lastFinalizedWindow;
            if (latest != null && latest.isBefore(cutoff)) {
                it.remove();
                removed++;
            }
        }
        return removed;
    }

    /** @return how many (dimension, value, metric) keys currently carry state */
    public int trackedKeys() {
        return states.size();
    }

    /**
     * The baseline statistics for one key, for tests and for logging.
     *
     * @param dimension      the dimension
     * @param dimensionValue the dimension value
     * @param metric         the metric
     * @return the baseline, or empty if the key has never been observed
     */
    public Optional<RollingWindowStats> baselineOf(String dimension, String dimensionValue, String metric) {
        KeyState state = states.get(key(dimension, dimensionValue, metric));
        return state == null ? Optional.empty() : Optional.of(state.baseline);
    }

    private Alert finalizeOpenWindow(KeyState state) {
        Instant scoredWindow = state.openWindowStart;
        double scoredValue = state.openValue;

        Alert alert = score(state, scoredWindow, scoredValue);

        state.baseline.add(scoredValue);
        state.lastFinalizedWindow = scoredWindow;
        return alert;
    }

    private Alert score(KeyState state, Instant windowStart, double value) {
        if (state.baseline.count() < minSamples) {
            // Still warming up. Alerting off two samples is how you get an alert channel nobody
            // reads by the end of the first day.
            return null;
        }

        double z = state.baseline.zScore(value, relativeStdDevFloor);
        double absZ = Math.abs(z);
        AlertSeverity severity = severityFor(absZ);
        if (severity == null) {
            return null;
        }

        boolean escalation = state.lastAlertSeverity == null || severity.isWorseThan(state.lastAlertSeverity);
        if (!escalation && state.lastAlertWindow != null && !cooldown.isZero()) {
            Instant cooldownEnds = state.lastAlertWindow.plus(cooldown);
            if (windowStart.isBefore(cooldownEnds)) {
                return null;
            }
        }

        state.lastAlertWindow = windowStart;
        state.lastAlertSeverity = severity;

        return new Alert(
                state.dimension,
                state.dimensionValue,
                state.metric,
                windowStart,
                value,
                state.baseline.mean(),
                state.baseline.standardDeviation(),
                z,
                state.baseline.count(),
                severity,
                z >= 0 ? Alert.Direction.SPIKE : Alert.Direction.DROP);
    }

    private AlertSeverity severityFor(double absZ) {
        if (absZ >= criticalZ) {
            return AlertSeverity.CRITICAL;
        }
        if (absZ >= severeZ) {
            return AlertSeverity.SEVERE;
        }
        if (absZ >= warningZ) {
            return AlertSeverity.WARNING;
        }
        return null;
    }

    /** Per-key detector state. Mutable, owned entirely by the enclosing detector. */
    private static final class KeyState implements Serializable {

        private static final long serialVersionUID = 1L;

        private final String dimension;
        private final String dimensionValue;
        private final String metric;
        private final RollingWindowStats baseline;

        private Instant openWindowStart;
        private double openValue;
        private Instant lastFinalizedWindow;
        private Instant lastAlertWindow;
        private AlertSeverity lastAlertSeverity;

        private KeyState(String dimension, String dimensionValue, String metric, int baselineWindows) {
            this.dimension = dimension;
            this.dimensionValue = dimensionValue;
            this.metric = metric;
            this.baseline = new RollingWindowStats(baselineWindows);
        }
    }
}
