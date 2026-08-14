package com.analytics.producer;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProducerOptionsTest {

    private static final String[] NO_ARGS = {};

    @Test
    @DisplayName("falls back to built-in defaults with no args and no environment")
    void defaults() {
        ProducerOptions o = ProducerOptions.parse(NO_ARGS, Map.of());

        assertEquals(ProducerOptions.DEFAULT_BOOTSTRAP_SERVERS, o.bootstrapServers());
        assertEquals(ProducerOptions.DEFAULT_TOPIC, o.topic());
        assertEquals(ProducerOptions.DEFAULT_EVENTS_PER_SECOND, o.eventsPerSecond());
        assertEquals(0, o.durationSeconds());
        assertFalse(o.burst());
    }

    @Test
    @DisplayName("environment variables override defaults")
    void environmentOverridesDefaults() {
        ProducerOptions o = ProducerOptions.parse(NO_ARGS, Map.of(
                "KAFKA_BOOTSTRAP_SERVERS", "broker:9092",
                "KAFKA_TOPIC", "custom.topic",
                "EVENTS_PER_SECOND", "250",
                "DURATION_SECONDS", "60"));

        assertEquals("broker:9092", o.bootstrapServers());
        assertEquals("custom.topic", o.topic());
        assertEquals(250, o.eventsPerSecond());
        assertEquals(60, o.durationSeconds());
    }

    @Test
    @DisplayName("command line flags override the environment")
    void flagsOverrideEnvironment() {
        ProducerOptions o = ProducerOptions.parse(
                new String[]{"--rate", "500", "--topic", "from-flag"},
                Map.of("EVENTS_PER_SECOND", "250", "KAFKA_TOPIC", "from-env"));

        assertEquals(500, o.eventsPerSecond());
        assertEquals("from-flag", o.topic());
    }

    @Test
    @DisplayName("blank environment values are ignored rather than treated as empty config")
    void blankEnvironmentIsIgnored() {
        ProducerOptions o = ProducerOptions.parse(NO_ARGS, Map.of("KAFKA_TOPIC", "   "));
        assertEquals(ProducerOptions.DEFAULT_TOPIC, o.topic());
    }

    @Test
    @DisplayName("--burst enables the anomaly and normalises the category")
    void burstFlag() {
        ProducerOptions o = ProducerOptions.parse(
                new String[]{"--burst", "--burst-category", "electronics"}, Map.of());

        assertTrue(o.burst());
        assertEquals("ELECTRONICS", o.burstCategory());
    }

    @Test
    @DisplayName("burst window is half open: active at the start second, inactive at the end")
    void burstWindowBoundaries() {
        ProducerOptions o = ProducerOptions.parse(
                new String[]{"--burst", "--burst-start", "30", "--burst-seconds", "20"}, Map.of());

        assertFalse(o.isBurstActiveAt(29));
        assertTrue(o.isBurstActiveAt(30));
        assertTrue(o.isBurstActiveAt(49));
        assertFalse(o.isBurstActiveAt(50));
    }

    @Test
    @DisplayName("burst is never active when the flag is off")
    void burstInactiveWhenDisabled() {
        ProducerOptions o = ProducerOptions.parse(NO_ARGS, Map.of());
        assertFalse(o.isBurstActiveAt(0));
        assertFalse(o.isBurstActiveAt(1_000));
    }

    @Test
    @DisplayName("duration of zero means run forever")
    void zeroDurationRunsForever() {
        ProducerOptions o = ProducerOptions.parse(NO_ARGS, Map.of());
        assertFalse(o.isFinishedAt(0));
        assertFalse(o.isFinishedAt(Long.MAX_VALUE));
    }

    @Test
    @DisplayName("a configured duration terminates the run")
    void durationTerminates() {
        ProducerOptions o = ProducerOptions.parse(new String[]{"--duration", "10"}, Map.of());
        assertFalse(o.isFinishedAt(9));
        assertTrue(o.isFinishedAt(10));
        assertTrue(o.isFinishedAt(11));
    }

    @Test
    @DisplayName("the same seed is carried through so a run is reproducible")
    void seedIsHonoured() {
        assertEquals(42L, ProducerOptions.parse(new String[]{"--seed", "42"}, Map.of()).seed());
    }

    @Test
    @DisplayName("unknown flags fail loudly instead of being ignored")
    void unknownFlagRejected() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> ProducerOptions.parse(new String[]{"--not-a-flag"}, Map.of()));
        assertTrue(e.getMessage().contains("--not-a-flag"));
    }

    @Test
    @DisplayName("a flag missing its value is rejected")
    void missingValueRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> ProducerOptions.parse(new String[]{"--rate"}, Map.of()));
    }

    @Test
    @DisplayName("non-numeric values are rejected")
    void nonNumericRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> ProducerOptions.parse(new String[]{"--rate", "fast"}, Map.of()));
    }

    @Test
    @DisplayName("a non-positive rate is rejected")
    void nonPositiveRateRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> ProducerOptions.parse(new String[]{"--rate", "0"}, Map.of()));
        assertThrows(IllegalArgumentException.class,
                () -> ProducerOptions.parse(new String[]{"--rate", "-5"}, Map.of()));
    }

    @Test
    @DisplayName("an unknown burst category is rejected so a typo cannot silently disable the anomaly")
    void unknownBurstCategoryRejected() {
        assertThrows(IllegalArgumentException.class, () -> ProducerOptions.parse(
                new String[]{"--burst", "--burst-category", "TOYS"}, Map.of()));
    }

    @Test
    @DisplayName("a burst multiplier of 1 or less is rejected as undetectable")
    void weakBurstMultiplierRejected() {
        assertThrows(IllegalArgumentException.class, () -> ProducerOptions.parse(
                new String[]{"--burst", "--burst-multiplier", "1.0"}, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> ProducerOptions.parse(
                new String[]{"--burst", "--burst-multiplier", "0.5"}, Map.of()));
    }

    @Test
    @DisplayName("usage text mentions every supported flag")
    void usageIsComplete() {
        String usage = ProducerOptions.usage();
        for (String flag : new String[]{"--bootstrap-servers", "--topic", "--rate", "--duration",
                "--burst", "--burst-category", "--burst-multiplier", "--burst-start",
                "--burst-seconds", "--seed"}) {
            assertTrue(usage.contains(flag), "usage should document " + flag);
        }
    }
}
