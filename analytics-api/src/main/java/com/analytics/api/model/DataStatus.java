package com.analytics.api.model;

/**
 * How much to trust the payload alongside it.
 *
 * <p>Every response this API produces carries one of these plus a human-readable message. That is
 * the whole graceful-degradation contract in one field: the dashboard renders "waiting for the
 * stream" for {@link #NO_DATA} and an explicit failure banner for {@link #UNAVAILABLE}, and it
 * never renders a zero that a visitor could mistake for a real measurement.
 *
 * <p>The alternative — returning {@code 200} with zeros, or a {@code 500} with a stack trace — is
 * the thing this exists to prevent. Zeros are indistinguishable from a genuinely quiet minute, and
 * a stack trace tells a dashboard user nothing they can act on.
 */
public enum DataStatus {

    /** Real data, fresh enough to be treated as live. */
    OK,

    /** Real data, but the newest window is older than the staleness threshold. */
    STALE,

    /** The backend answered and holds nothing yet. Normal before the stream is started. */
    NO_DATA,

    /** The backend could not be reached or failed. No numbers are returned. */
    UNAVAILABLE,

    /** The backend is switched off by configuration. Distinct from broken. */
    DISABLED
}
