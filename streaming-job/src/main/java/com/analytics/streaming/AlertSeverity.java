package com.analytics.streaming;

/**
 * How bad an anomaly is, ordered from least to most severe.
 *
 * <p>The ladder exists so that the cooldown in {@link AlertDetector} can suppress repeats of an
 * anomaly the operator already knows about, while still letting a genuine escalation through. An
 * alerting system that cannot escalate trains people to ignore it; one that cannot suppress does
 * the same thing faster.
 *
 * <p>The z-score thresholds are not constants here on purpose: they are configuration
 * ({@link JobConfig#anomalyWarningZ()} and friends), because the right threshold depends on how
 * noisy the traffic is, and that is a property of the deployment rather than of the code.
 */
public enum AlertSeverity {

    /** Unusual, worth a dashboard highlight. */
    WARNING,

    /** Clearly outside normal behaviour; someone should look now. */
    SEVERE,

    /** Extreme. Either a genuine incident or the pipeline is lying to you. */
    CRITICAL;

    /**
     * Whether this severity is at least as severe as another.
     *
     * @param other the severity to compare against
     * @return true if this is the same or worse
     */
    public boolean isAtLeast(AlertSeverity other) {
        return this.ordinal() >= other.ordinal();
    }

    /**
     * Whether this severity is strictly worse than another.
     *
     * @param other the severity to compare against
     * @return true if this is worse
     */
    public boolean isWorseThan(AlertSeverity other) {
        return this.ordinal() > other.ordinal();
    }
}
