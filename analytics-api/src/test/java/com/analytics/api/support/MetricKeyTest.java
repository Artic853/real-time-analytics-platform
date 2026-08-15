package com.analytics.api.support;

import com.analytics.common.Metrics;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pins the API's key parsing against {@code common}'s key construction.
 *
 * <p>This is the test that matters most in this module. The streaming job writes keys with
 * {@link Metrics#redisKey()} and this API reads them by parsing; if the two ever disagree, the
 * symptom is an API that returns empty results with no error in either process — nothing throws,
 * nothing logs, the dashboard is simply blank. So the round trip is asserted against the real
 * {@code common} implementation across every dimension and value the contract enumerates, rather
 * than against a hand-written example that could drift with it.
 */
class MetricKeyTest {

    private static final String[] CATEGORIES =
            {"ELECTRONICS", "FASHION", "HOME_KITCHEN", "BOOKS", "SPORTS", "GROCERY"};
    private static final String[] REGIONS =
            {"AP_SOUTH", "US_EAST", "US_WEST", "EU_WEST", "AP_SOUTHEAST"};

    @Test
    @DisplayName("every key common can write, this parses back to the same triple")
    void roundTripsAgainstCommon() {
        long[] windows = {0L, 1L, 1_786_702_500_000L, Instant.parse("2026-08-14T10:15:00Z").toEpochMilli()};

        for (long millis : windows) {
            Instant windowStart = Instant.ofEpochMilli(millis);
            assertRoundTrip(Metrics.DIMENSION_GLOBAL, Metrics.DIMENSION_GLOBAL, windowStart);
            for (String category : CATEGORIES) {
                assertRoundTrip(Metrics.DIMENSION_CATEGORY, category, windowStart);
            }
            for (String region : REGIONS) {
                assertRoundTrip(Metrics.DIMENSION_REGION, region, windowStart);
            }
        }
    }

    private static void assertRoundTrip(String dimension, String value, Instant windowStart) {
        String written = Metrics.redisKey(dimension, value, windowStart);   // what the Spark job writes
        MetricKey parsed = MetricKey.parse(written).orElseThrow(
                () -> new AssertionError("Could not parse a key common produced: " + written));
        assertEquals(dimension, parsed.dimension(), written);
        assertEquals(value, parsed.dimensionValue(), written);
        assertEquals(windowStart, parsed.windowStart(), written);
        assertEquals(written, parsed.toRedisKey(), "toRedisKey must reproduce common's key exactly");
    }

    @Test
    @DisplayName("a full Metrics instance's own key parses back to its own fields")
    void roundTripsAnInstanceKey() {
        Metrics metrics = new Metrics(
                Instant.parse("2026-08-14T10:15:00Z"),
                Instant.parse("2026-08-14T10:16:00Z"),
                Metrics.DIMENSION_CATEGORY, "ELECTRONICS",
                1842L, 147L, new java.math.BigDecimal("62431.55"), 1203L, false,
                Instant.parse("2026-08-14T10:16:02.418Z"));

        MetricKey parsed = MetricKey.parse(metrics.redisKey()).orElseThrow();
        assertEquals(metrics.dimension(), parsed.dimension());
        assertEquals(metrics.dimensionValue(), parsed.dimensionValue());
        assertEquals(metrics.windowStart(), parsed.windowStart());
        assertEquals("metrics:CATEGORY:ELECTRONICS:1786702500000", metrics.redisKey());
    }

    @ParameterizedTest
    @DisplayName("keys this API did not write are skipped, not mis-parsed")
    @ValueSource(strings = {
            "stream:progress:hot-metrics",     // the streaming job writes this into the same database
            "metrics:",
            "metrics:CATEGORY",
            "metrics:CATEGORY:ELECTRONICS",
            "metrics:CATEGORY:ELECTRONICS:notanumber",
            "metrics:CATEGORY:ELECTRONICS:-5",
            "metrics::ELECTRONICS:1",
            "metrics:CATEGORY::1",
            "xmetrics:CATEGORY:ELECTRONICS:1",
            ""
    })
    void rejectsForeignKeys(String key) {
        assertTrue(MetricKey.parse(key).isEmpty(), "should have rejected: " + key);
    }

    @Test
    @DisplayName("a null key is rejected rather than throwing")
    void rejectsNull() {
        Optional<MetricKey> parsed = MetricKey.parse(null);
        assertTrue(parsed.isEmpty());
    }

    @Test
    @DisplayName("a dimension value containing a colon still parses, because it is read from the right")
    void handlesColonsInValues() {
        String key = Metrics.redisKey("CATEGORY", "ODD:VALUE", Instant.ofEpochMilli(1000L));
        MetricKey parsed = MetricKey.parse(key).orElseThrow();
        assertEquals("CATEGORY", parsed.dimension());
        assertEquals("ODD:VALUE", parsed.dimensionValue());
        assertEquals(Instant.ofEpochMilli(1000L), parsed.windowStart());
    }

    @Test
    @DisplayName("scan patterns narrow correctly and escape glob metacharacters")
    void buildsScanPatterns() {
        assertEquals("metrics:*:*:*", MetricKey.scanPattern(null, null));
        assertEquals("metrics:*:*:*", MetricKey.scanPattern("  ", ""));
        assertEquals("metrics:CATEGORY:*:*", MetricKey.scanPattern("CATEGORY", null));
        assertEquals("metrics:CATEGORY:ELECTRONICS:*", MetricKey.scanPattern("CATEGORY", "ELECTRONICS"));
        // A value carrying a glob metacharacter must match literally, not widen the scan.
        assertEquals("metrics:CATEGORY:A\\*B:*", MetricKey.scanPattern("CATEGORY", "A*B"));
        assertEquals("metrics:CATEGORY:A\\?B:*", MetricKey.scanPattern("CATEGORY", "A?B"));
    }

    @Test
    @DisplayName("keys order oldest window first")
    void ordersByWindow() {
        MetricKey older = new MetricKey("CATEGORY", "BOOKS", Instant.ofEpochMilli(1000L));
        MetricKey newer = new MetricKey("CATEGORY", "BOOKS", Instant.ofEpochMilli(2000L));
        assertTrue(older.compareTo(newer) < 0);
        assertFalse(newer.compareTo(older) < 0);
    }
}
