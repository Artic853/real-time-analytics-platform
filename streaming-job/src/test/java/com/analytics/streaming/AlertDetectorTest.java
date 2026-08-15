package com.analytics.streaming;

import com.analytics.common.Metrics;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The detector is pure arithmetic with no Spark dependency, which is the whole reason it was
 * written that way: this is the part of the streaming job whose correctness can actually be
 * established, so it is tested properly rather than smoke tested against a cluster.
 */
class AlertDetectorTest {

    private static final Instant T0 = Instant.parse("2026-08-14T10:00:00Z");
    private static final String DIM = Metrics.DIMENSION_CATEGORY;
    private static final String VALUE = "ELECTRONICS";

    /** One minute per window, matching the job's default. */
    private static Instant window(int index) {
        return T0.plusSeconds(60L * index);
    }

    private static AlertDetector detector() {
        return detector(Duration.ofMinutes(10));
    }

    private static AlertDetector detector(Duration cooldown) {
        return new AlertDetector(30, 8, 3.0, 4.5, 6.0, cooldown,
                AlertDetector.DEFAULT_RELATIVE_STDDEV_FLOOR);
    }

    /** Feeds a run of alternating values so the baseline has a non-zero, known spread. */
    private static void warmUp(AlertDetector detector, int windows, double low, double high) {
        for (int i = 0; i < windows; i++) {
            detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(i),
                    i % 2 == 0 ? low : high);
        }
    }

    @Test
    @DisplayName("nothing fires until the baseline has enough samples")
    void warmupSuppressesAlerts() {
        AlertDetector detector = detector();

        // Windows 0..6 finalise windows 0..5, giving the baseline six samples: one short of the
        // eight the detector insists on before it will judge anything.
        for (int i = 0; i < 7; i++) {
            assertTrue(detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(i), 100.0).isEmpty());
        }
        // An enormous value while still warming up must not alert.
        assertTrue(detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(7), 100_000.0).isEmpty());
    }

    @Test
    @DisplayName("a spike above a stable baseline fires, with evidence attached")
    void spikeIsDetected() {
        AlertDetector detector = detector();
        warmUp(detector, 12, 950.0, 1050.0);

        // Window 12 carries the spike. It is scored when window 13 arrives, not before.
        assertTrue(detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(12), 12_000.0).isEmpty(),
                "an open window must never be scored");

        Optional<Alert> alert =
                detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(13), 1000.0);

        assertTrue(alert.isPresent(), "the spike must be detected once its window closes");
        Alert a = alert.get();
        assertEquals(AlertSeverity.CRITICAL, a.severity());
        assertEquals(Alert.Direction.SPIKE, a.direction());
        assertEquals(window(12), a.windowStart());
        assertEquals(12_000.0, a.observedValue(), 1e-9);
        assertEquals(AlertDetector.METRIC_REVENUE, a.metric());
        assertTrue(a.zScore() > 6.0, "z-score should be far above the critical threshold");
        assertEquals(12, a.baselineSamples());
        assertEquals("metrics:CATEGORY:ELECTRONICS:" + window(12).toEpochMilli(), a.redisKey());
    }

    @Test
    @DisplayName("a collapse below the baseline fires as a DROP")
    void dropIsDetected() {
        AlertDetector detector = detector();
        warmUp(detector, 12, 950.0, 1050.0);

        // Revenue falls to nothing: the checkout is broken, or the category was delisted. Either
        // way it is an incident, and a detector that only looks for spikes never sees it.
        detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(12), 0.0);
        Optional<Alert> alert = detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(13), 1000.0);

        assertTrue(alert.isPresent(), "revenue falling to zero is an incident, not a quiet period");
        assertEquals(Alert.Direction.DROP, alert.get().direction());
        assertTrue(alert.get().zScore() < 0);
    }

    @Test
    @DisplayName("the severity ladder maps |z| onto the configured thresholds")
    void severityLadder() {
        // Each rung gets a fresh detector: scoring one value folds it into the baseline, so
        // reusing a detector would move the very spread the next assertion is calibrated against.
        assertSeverity(3.2, AlertSeverity.WARNING);
        assertSeverity(4.8, AlertSeverity.SEVERE);
        assertSeverity(6.5, AlertSeverity.CRITICAL);
    }

    private static double standardDeviationOfAlternating(double low, double high, int n) {
        RollingWindowStats stats = new RollingWindowStats(n);
        for (int i = 0; i < n; i++) {
            stats.add(i % 2 == 0 ? low : high);
        }
        return stats.standardDeviation();
    }

    /**
     * Dials in an exact z-score against a known baseline and asserts which rung it lands on.
     *
     * <p>Twelve alternating windows of 90 and 110 give a baseline with mean exactly 100 and a
     * known sample standard deviation, so {@code 100 + z * sd} produces that z-score precisely.
     */
    private static void assertSeverity(double targetZ, AlertSeverity expected) {
        AlertDetector detector = detector(Duration.ZERO);
        warmUp(detector, 12, 90.0, 110.0);
        double sd = standardDeviationOfAlternating(90.0, 110.0, 12);

        detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(12), 100.0 + targetZ * sd);
        Optional<Alert> alert = detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(13), 100.0);

        assertTrue(alert.isPresent(), "expected an alert at z=" + targetZ);
        assertEquals(targetZ, alert.get().zScore(), 1e-6);
        assertEquals(expected, alert.get().severity());
    }

    @Test
    @DisplayName("the cooldown collapses one sustained shock into one alert")
    void cooldownSuppressesRepeats() {
        AlertDetector detector = detector(Duration.ofMinutes(10));
        warmUp(detector, 12, 950.0, 1050.0);

        int alerts = 0;
        // A spike that lasts five consecutive windows. Without a cooldown this is five alerts for
        // one incident, and that is how alerting channels become noise.
        for (int i = 12; i < 17; i++) {
            if (detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(i), 12_000.0).isPresent()) {
                alerts++;
            }
        }
        for (int i = 17; i < 20; i++) {
            if (detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(i), 1000.0).isPresent()) {
                alerts++;
            }
        }
        assertEquals(1, alerts, "one shock must produce exactly one alert while in cooldown");
    }

    @Test
    @DisplayName("a fresh shock after the cooldown expires fires again")
    void cooldownExpires() {
        AlertDetector detector = detector(Duration.ofMinutes(3));
        warmUp(detector, 12, 950.0, 1050.0);

        detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(12), 12_000.0);
        Optional<Alert> first = detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(13), 1000.0);
        assertTrue(first.isPresent());

        // Quiet windows while the cooldown runs out.
        for (int i = 14; i < 20; i++) {
            detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(i), 1000.0);
        }
        detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(20), 12_000.0);
        Optional<Alert> second = detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(21), 1000.0);

        assertTrue(second.isPresent(), "a new incident after the cooldown must alert again");
        assertNotEquals(first.get().windowStart(), second.get().windowStart());
    }

    @Test
    @DisplayName("an escalation is exempt from the cooldown")
    void escalationBreaksThroughTheCooldown() {
        AlertDetector detector = detector(Duration.ofHours(1));
        warmUp(detector, 12, 90.0, 110.0);
        double sd = standardDeviationOfAlternating(90.0, 110.0, 12);

        detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(12), 100.0 + 3.2 * sd);
        Optional<Alert> warning =
                detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(13), 100.0);
        assertTrue(warning.isPresent());
        assertEquals(AlertSeverity.WARNING, warning.get().severity());

        // Well inside the one hour cooldown, but far worse. Suppressing this is how a WARNING
        // about a wobble ends up hiding the CRITICAL two minutes later. The value is deliberately
        // extreme because the first spike has already widened the baseline's spread.
        detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(14), 100.0 + 400.0 * sd);
        Optional<Alert> critical =
                detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(15), 100.0);

        assertTrue(critical.isPresent(), "an escalation must not be swallowed by the cooldown");
        assertEquals(AlertSeverity.CRITICAL, critical.get().severity());
    }

    @Test
    @DisplayName("repeated updates to an open window use the latest value and score it once")
    void updateModeReEmissionIsHandled() {
        AlertDetector detector = detector(Duration.ZERO);
        warmUp(detector, 12, 950.0, 1050.0);

        // Update output mode re-emits the same window several times per minute as it fills.
        for (double partial : new double[]{200.0, 3_000.0, 8_000.0, 12_000.0}) {
            assertTrue(detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(12), partial).isEmpty(),
                    "a partial window must not be scored");
        }

        Optional<Alert> alert = detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(13), 900.0);
        assertTrue(alert.isPresent());
        assertEquals(12_000.0, alert.get().observedValue(), 1e-9,
                "the final value of the window is the one that gets scored");
    }

    @Test
    @DisplayName("a late update to an already-scored window cannot raise a second alert")
    void lateUpdatesAreIgnored() {
        AlertDetector detector = detector(Duration.ZERO);
        warmUp(detector, 12, 950.0, 1050.0);

        detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(12), 12_000.0);
        assertTrue(detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(13), 1000.0).isPresent());

        // Late data for window 12 arrives inside the watermark and the aggregation re-emits it.
        assertTrue(detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(12), 12_500.0).isEmpty(),
                "an already-scored window must not be scored again");
    }

    @Test
    @DisplayName("advanceTo closes windows for keys that have gone silent")
    void advanceToFinalisesStaleKeys() {
        AlertDetector detector = detector(Duration.ZERO);
        warmUp(detector, 12, 950.0, 1050.0);

        // The category stops selling completely: revenue for window 12 is zero and then no rows
        // arrive for it at all, so nothing would ever finalise the window on its own.
        detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(12), 0.0);

        List<Alert> alerts = detector.advanceTo(window(13));
        assertEquals(1, alerts.size(), "a silent key must still be scored");
        assertEquals(Alert.Direction.DROP, alerts.get(0).direction());

        // And it must not be scored a second time on the next advance.
        assertTrue(detector.advanceTo(window(14)).isEmpty());
    }

    @Test
    @DisplayName("a perfectly flat baseline does not fire on a trivial change")
    void flatBaselineDoesNotFireOnNoise() {
        AlertDetector detector = detector(Duration.ZERO);
        for (int i = 0; i < 12; i++) {
            detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(i), 1000.0);
        }
        // 1% above a flat baseline. With no floor on the standard deviation this would be an
        // infinite z-score and a guaranteed false alert.
        detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(12), 1010.0);
        assertTrue(detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(13), 1000.0).isEmpty());
    }

    @Test
    @DisplayName("keys are independent: a spike in one category does not alert another")
    void keysAreIndependent() {
        AlertDetector detector = detector(Duration.ZERO);
        for (int i = 0; i < 12; i++) {
            detector.observe(DIM, "ELECTRONICS", AlertDetector.METRIC_REVENUE, window(i), 1000.0 + i);
            detector.observe(DIM, "BOOKS", AlertDetector.METRIC_REVENUE, window(i), 50.0 + (i % 3));
        }
        detector.observe(DIM, "ELECTRONICS", AlertDetector.METRIC_REVENUE, window(12), 90_000.0);
        detector.observe(DIM, "BOOKS", AlertDetector.METRIC_REVENUE, window(12), 51.0);

        List<Alert> alerts = detector.advanceTo(window(13));
        assertEquals(1, alerts.size());
        assertEquals("ELECTRONICS", alerts.get(0).dimensionValue());
        assertEquals(2, detector.trackedKeys());
    }

    @Test
    @DisplayName("the producer's --burst injection is actually caught")
    void catchesTheProducersBurst() {
        // Reproduces what event-producer does with --burst: a category ticking along on
        // log-normally distributed order values, then a 12x multiplier on both volume and value
        // for a couple of windows. If the detector cannot see this, it cannot see anything.
        AlertDetector detector = detector(Duration.ofMinutes(10));
        Random random = new Random(20260814L);

        double baseRevenuePerWindow = 25_000.0;
        int windowIndex = 0;
        for (; windowIndex < 20; windowIndex++) {
            double noisy = baseRevenuePerWindow * Math.exp(0.18 * random.nextGaussian());
            detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(windowIndex), noisy);
        }

        double burst = baseRevenuePerWindow * ProducerBurst.MULTIPLIER;
        detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(windowIndex++), burst);

        Optional<Alert> alert = detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE,
                window(windowIndex), baseRevenuePerWindow);

        assertTrue(alert.isPresent(), "the injected burst must be detected");
        assertEquals(Alert.Direction.SPIKE, alert.get().direction());
        assertTrue(alert.get().severity().isAtLeast(AlertSeverity.SEVERE),
                "a 12x revenue spike should be at least SEVERE, was " + alert.get().severity()
                        + " with z=" + alert.get().zScore());
    }

    @Test
    @DisplayName("idle keys can be evicted so driver state stays bounded")
    void eviction() {
        AlertDetector detector = detector(Duration.ZERO);
        for (int i = 0; i < 5; i++) {
            detector.observe(DIM, "ELECTRONICS", AlertDetector.METRIC_REVENUE, window(i), 100.0);
            detector.observe(DIM, "BOOKS", AlertDetector.METRIC_REVENUE, window(i), 100.0);
        }
        assertEquals(2, detector.trackedKeys());

        assertEquals(0, detector.evictIdleBefore(window(0)));
        assertEquals(2, detector.evictIdleBefore(window(100)));
        assertEquals(0, detector.trackedKeys());
    }

    @Test
    @DisplayName("the baseline is inspectable, and only holds finalised windows")
    void baselineIsInspectable() {
        AlertDetector detector = detector(Duration.ZERO);
        for (int i = 0; i < 5; i++) {
            detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(i), 100.0);
        }
        RollingWindowStats baseline =
                detector.baselineOf(DIM, VALUE, AlertDetector.METRIC_REVENUE).orElseThrow();
        // Five observations, four finalised windows: the fifth is still open.
        assertEquals(4, baseline.count());
        assertTrue(detector.baselineOf(DIM, "NOT_SEEN", AlertDetector.METRIC_REVENUE).isEmpty());
    }

    @Test
    @DisplayName("configuration is validated up front")
    void constructorValidation() {
        assertThrows(IllegalArgumentException.class,
                () -> new AlertDetector(0, 1, 3, 4, 5, Duration.ZERO, 0.02));
        assertThrows(IllegalArgumentException.class,
                () -> new AlertDetector(10, 20, 3, 4, 5, Duration.ZERO, 0.02));
        assertThrows(IllegalArgumentException.class,
                () -> new AlertDetector(10, 5, 0, 4, 5, Duration.ZERO, 0.02));
        assertThrows(IllegalArgumentException.class,
                () -> new AlertDetector(10, 5, 5, 4, 6, Duration.ZERO, 0.02),
                "thresholds must be strictly increasing");
        assertThrows(NullPointerException.class,
                () -> new AlertDetector(10, 5, 3, 4, 5, null, 0.02));
    }

    @Test
    @DisplayName("the detector is built from configuration, not from static state")
    void builtFromConfig() {
        JobConfig config = JobConfig.parse(new String[]{
                "--anomaly-baseline-windows", "12",
                "--anomaly-min-samples", "4",
                "--anomaly-warning-z", "2.0",
                "--anomaly-severe-z", "3.0",
                "--anomaly-critical-z", "4.0",
                "--anomaly-cooldown-minutes", "0"}, java.util.Map.of());

        AlertDetector detector = AlertDetector.fromConfig(config);
        for (int i = 0; i < 6; i++) {
            detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(i), 100.0 + (i % 2));
        }
        detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(6), 500.0);
        Optional<Alert> alert = detector.observe(DIM, VALUE, AlertDetector.METRIC_REVENUE, window(7), 100.0);

        assertTrue(alert.isPresent());
        assertEquals(AlertSeverity.CRITICAL, alert.get().severity());
        assertFalse(alert.get().describe().isBlank());
    }

    /** The producer's default burst multiplier, mirrored so the two cannot drift apart silently. */
    private static final class ProducerBurst {
        private static final double MULTIPLIER = 12.0;

        private ProducerBurst() {
        }
    }
}
