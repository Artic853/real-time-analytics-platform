package com.analytics.streaming;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RollingWindowStatsTest {

    private static final double EPS = 1e-9;

    @Test
    @DisplayName("an empty window reports zero rather than NaN")
    void emptyWindow() {
        RollingWindowStats stats = new RollingWindowStats(4);
        assertTrue(stats.isEmpty());
        assertEquals(0, stats.count());
        assertEquals(0.0, stats.mean(), EPS);
        assertEquals(0.0, stats.standardDeviation(), EPS);
        assertEquals(0.0, stats.zScore(100.0, 0.02), EPS);
    }

    @Test
    @DisplayName("mean and sample standard deviation match the textbook values")
    void meanAndStandardDeviation() {
        RollingWindowStats stats = new RollingWindowStats(10);
        for (double v : new double[]{2, 4, 4, 4, 5, 5, 7, 9}) {
            stats.add(v);
        }
        assertEquals(5.0, stats.mean(), EPS);
        // Population sd of this classic sample is 2.0; the Bessel-corrected sample sd is
        // sqrt(32/7) = 2.13809. Getting this wrong understates spread and inflates every z-score.
        assertEquals(Math.sqrt(32.0 / 7.0), stats.standardDeviation(), 1e-9);
    }

    @Test
    @DisplayName("a single observation has no spread, so the standard deviation is zero")
    void singleObservation() {
        RollingWindowStats stats = new RollingWindowStats(4);
        stats.add(42.0);
        assertEquals(42.0, stats.mean(), EPS);
        assertEquals(0.0, stats.standardDeviation(), EPS);
    }

    @Test
    @DisplayName("the window evicts oldest first once it is full")
    void ringBufferEviction() {
        RollingWindowStats stats = new RollingWindowStats(3);
        stats.add(1);
        stats.add(2);
        stats.add(3);
        stats.add(4);

        assertEquals(3, stats.count());
        assertEquals(3, stats.capacity());
        assertArrayEquals(new double[]{2, 3, 4}, stats.snapshot(), EPS);
        assertEquals(3.0, stats.mean(), EPS);
    }

    @Test
    @DisplayName("the candidate value is scored against the baseline, not included in it")
    void zScoreExcludesTheCandidate() {
        RollingWindowStats stats = new RollingWindowStats(10);
        for (int i = 0; i < 10; i++) {
            stats.add(i % 2 == 0 ? 9.0 : 11.0);
        }
        // baseline: mean 10, sd = sqrt(sum((+-1)^2)/9) = sqrt(10/9)
        double sd = Math.sqrt(10.0 / 9.0);
        assertEquals(10.0, stats.mean(), EPS);
        assertEquals(sd, stats.standardDeviation(), EPS);

        // 20 is ten above a baseline whose spread is ~1.054, so z ~ 9.5. Had the candidate been
        // folded in first, the mean would have moved to 10.9 and the z-score would have collapsed.
        assertEquals(10.0 / sd, stats.zScore(20.0, 0.0), 1e-9);
    }

    @Test
    @DisplayName("a flat baseline does not produce an infinite z-score")
    void flatBaselineIsFloored() {
        RollingWindowStats stats = new RollingWindowStats(10);
        for (int i = 0; i < 10; i++) {
            stats.add(100.0);
        }
        assertEquals(0.0, stats.standardDeviation(), EPS);

        // Standard deviation is zero, so the denominator falls back to 2% of the mean = 2.0.
        double z = stats.zScore(110.0, 0.02);
        assertTrue(Double.isFinite(z), "z must stay finite on a zero-variance baseline");
        assertEquals(5.0, z, 1e-9);

        // And a value equal to the baseline is still exactly zero.
        assertEquals(0.0, stats.zScore(100.0, 0.02), EPS);
    }

    @Test
    @DisplayName("a drop below the baseline yields a negative z-score")
    void negativeZScoreForDrops() {
        RollingWindowStats stats = new RollingWindowStats(10);
        for (int i = 0; i < 10; i++) {
            stats.add(i % 2 == 0 ? 99.0 : 101.0);
        }
        assertTrue(stats.zScore(50.0, 0.02) < 0);
    }

    @Test
    @DisplayName("a zero baseline still floors the denominator with the absolute backstop")
    void zeroBaseline() {
        RollingWindowStats stats = new RollingWindowStats(5);
        for (int i = 0; i < 5; i++) {
            stats.add(0.0);
        }
        assertTrue(Double.isFinite(stats.zScore(0.0, 0.02)));
        assertEquals(0.0, stats.zScore(0.0, 0.02), EPS);
    }

    @Test
    @DisplayName("invalid capacity and non-finite observations are rejected")
    void validation() {
        assertThrows(IllegalArgumentException.class, () -> new RollingWindowStats(0));
        assertThrows(IllegalArgumentException.class, () -> new RollingWindowStats(-1));

        RollingWindowStats stats = new RollingWindowStats(2);
        assertThrows(IllegalArgumentException.class, () -> stats.add(Double.NaN));
        assertThrows(IllegalArgumentException.class, () -> stats.add(Double.POSITIVE_INFINITY));
    }
}
