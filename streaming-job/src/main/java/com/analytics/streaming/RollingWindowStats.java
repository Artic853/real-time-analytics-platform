package com.analytics.streaming;

import java.io.Serializable;

/**
 * A fixed-capacity rolling window of observations with mean and sample standard deviation.
 *
 * <p>Backed by a ring buffer, so adding an observation is O(1) and memory is bounded no matter how
 * long the job runs. Mean and standard deviation are recomputed by a linear pass over the buffer
 * rather than maintained incrementally: with a capacity in the tens that is a handful of
 * floating point operations, and it avoids the numerical drift that incremental "sum and sum of
 * squares" accumulators develop over millions of updates. Welford's algorithm would fix the drift
 * too, but at this size there is nothing to gain from the extra complexity.
 *
 * <p><b>No Spark, Kafka or Redis imports.</b> This is deliberate: the statistics behind anomaly
 * detection are the part of this job that most needs to be genuinely tested, and that is only
 * possible if the class compiles and runs without a cluster.
 *
 * <p>Not thread safe. Each instance is owned by a single {@link AlertDetector} key and the
 * detector runs on the driver, single threaded per micro-batch.
 */
public final class RollingWindowStats implements Serializable {

    private static final long serialVersionUID = 1L;

    private final double[] buffer;
    private int size;
    private int next;

    /**
     * Creates an empty rolling window.
     *
     * @param capacity how many of the most recent observations to retain; must be positive
     */
    public RollingWindowStats(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive, got " + capacity);
        }
        this.buffer = new double[capacity];
        this.size = 0;
        this.next = 0;
    }

    /**
     * Adds an observation, evicting the oldest one once the window is full.
     *
     * @param value the observation; must be finite
     */
    public void add(double value) {
        if (!Double.isFinite(value)) {
            throw new IllegalArgumentException("observation must be finite, got " + value);
        }
        buffer[next] = value;
        next = (next + 1) % buffer.length;
        if (size < buffer.length) {
            size++;
        }
    }

    /** @return how many observations the window currently holds */
    public int count() {
        return size;
    }

    /** @return the maximum number of observations retained */
    public int capacity() {
        return buffer.length;
    }

    /** @return true when no observation has been recorded yet */
    public boolean isEmpty() {
        return size == 0;
    }

    /** @return the arithmetic mean of the retained observations, or 0 when empty */
    public double mean() {
        if (size == 0) {
            return 0.0;
        }
        double total = 0.0;
        for (int i = 0; i < size; i++) {
            total += buffer[i];
        }
        return total / size;
    }

    /**
     * Sample standard deviation of the retained observations.
     *
     * <p>Uses the {@code n - 1} (Bessel corrected) denominator because the retained observations
     * are a sample of the traffic, not the entire population. With {@code n} in the denominator
     * the spread is underestimated, which inflates every z-score and produces false alerts.
     *
     * @return the sample standard deviation, or 0 when fewer than two observations are held
     */
    public double standardDeviation() {
        if (size < 2) {
            return 0.0;
        }
        double mean = mean();
        double sumSquares = 0.0;
        for (int i = 0; i < size; i++) {
            double d = buffer[i] - mean;
            sumSquares += d * d;
        }
        return Math.sqrt(sumSquares / (size - 1));
    }

    /**
     * The z-score of a candidate value against the observations currently retained.
     *
     * <p>The candidate is deliberately <b>not</b> part of the baseline: scoring a value against a
     * baseline that already contains it drags the mean toward the value and shrinks its own
     * z-score, which is exactly backwards for outlier detection. Callers add the value afterwards,
     * once it has been scored.
     *
     * <p>A zero or near-zero standard deviation would send the z-score to infinity on any change
     * at all, so the denominator is floored. The floor is proportional to the mean
     * ({@code relativeFloor}) with an absolute backstop, which means "a perfectly flat baseline
     * still needs a change of at least this fraction of its own level to be interesting".
     *
     * @param value         the candidate observation
     * @param relativeFloor minimum standard deviation as a fraction of the mean, e.g. 0.01
     * @return the signed z-score; positive above the baseline, negative below. Zero when the
     *         window is empty or the floored denominator is still zero
     */
    public double zScore(double value, double relativeFloor) {
        if (size == 0) {
            return 0.0;
        }
        double mean = mean();
        double sd = standardDeviation();
        double floor = Math.max(Math.abs(mean) * relativeFloor, 1e-9);
        double denominator = Math.max(sd, floor);
        if (denominator <= 0.0) {
            return 0.0;
        }
        return (value - mean) / denominator;
    }

    /** @return the observations in insertion order, oldest first; a defensive copy */
    public double[] snapshot() {
        double[] out = new double[size];
        int start = (size == buffer.length) ? next : 0;
        for (int i = 0; i < size; i++) {
            out[i] = buffer[(start + i) % buffer.length];
        }
        return out;
    }

    @Override
    public String toString() {
        return "RollingWindowStats{count=" + size + "/" + buffer.length
                + ", mean=" + mean() + ", sd=" + standardDeviation() + '}';
    }
}
