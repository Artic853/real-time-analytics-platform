package com.analytics.api.ws;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The flag merge that decides whether this service quietly breaks somebody else's subscriber.
 *
 * <p>{@code CONFIG SET notify-keyspace-events} replaces the whole string. Writing the flags this
 * bridge needs without reading what is already there switches off any class another consumer
 * depends on, and the resulting bug — a different application's listener stops firing after this
 * one is deployed — is very hard to trace back here.
 */
class LiveMetricsBridgeTest {

    @Test
    @DisplayName("with notifications off, exactly the required flags are set")
    void enablesFromEmpty() {
        assertEquals("E$", LiveMetricsBridge.mergeFlags("", LiveMetricsBridge.REQUIRED_FLAGS));
        assertEquals("E$", LiveMetricsBridge.mergeFlags(null, LiveMetricsBridge.REQUIRED_FLAGS));
        assertEquals("E$", LiveMetricsBridge.mergeFlags("   ", LiveMetricsBridge.REQUIRED_FLAGS));
    }

    @Test
    @DisplayName("existing flags are preserved, not replaced")
    void preservesExistingFlags() {
        // Somebody else is listening for expiry events on the key-space channel. Both survive.
        assertEquals("Kx" + "E$", LiveMetricsBridge.mergeFlags("Kx", LiveMetricsBridge.REQUIRED_FLAGS));
        assertEquals("KEx$", LiveMetricsBridge.mergeFlags("KEx", LiveMetricsBridge.REQUIRED_FLAGS));
    }

    @Test
    @DisplayName("an already sufficient configuration is left untouched")
    void isIdempotent() {
        assertEquals("KEA", LiveMetricsBridge.mergeFlags("KEA", LiveMetricsBridge.REQUIRED_FLAGS));
        assertEquals("E$", LiveMetricsBridge.mergeFlags("E$", LiveMetricsBridge.REQUIRED_FLAGS));
        assertEquals("$E", LiveMetricsBridge.mergeFlags("$E", LiveMetricsBridge.REQUIRED_FLAGS));
    }

    @Test
    @DisplayName("'A' already implies '$', so it is honoured rather than duplicated")
    void understandsTheAliasFlag() {
        // A is an alias for g$lshztdxea. Appending '$' would be harmless but noisy, and a config
        // value that grows on every restart is its own small bug.
        assertEquals("EA", LiveMetricsBridge.mergeFlags("EA", LiveMetricsBridge.REQUIRED_FLAGS));
        assertEquals("AE", LiveMetricsBridge.mergeFlags("A", LiveMetricsBridge.REQUIRED_FLAGS));
    }

    @Test
    @DisplayName("the required flags are the minimum the SETEX path actually needs")
    void requiresKeyEventAndStringClasses() {
        // E: key-event channels (__keyevent@<db>__:set). $: string commands, the class SETEX
        // belongs to. Without either, Redis delivers nothing and the bridge would sit silent.
        assertTrue(LiveMetricsBridge.REQUIRED_FLAGS.indexOf('E') >= 0);
        assertTrue(LiveMetricsBridge.REQUIRED_FLAGS.indexOf('$') >= 0);
        // K is deliberately absent: subscribing only to key-event channels halves the messages.
        assertEquals(-1, LiveMetricsBridge.REQUIRED_FLAGS.indexOf('K'));
    }
}
