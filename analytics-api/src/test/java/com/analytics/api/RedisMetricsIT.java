package com.analytics.api;

import com.analytics.api.model.DataStatus;
import com.analytics.api.model.Responses;
import com.analytics.api.service.HotMetricsService;
import com.analytics.api.service.RedisMetricsRepository;
import com.analytics.api.support.MetricsCodec;
import com.analytics.common.Metrics;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The read path against a real Redis.
 *
 * <p>What this covers that the unit tests cannot: that {@code SCAN} with a {@code MATCH} pattern
 * built by {@link com.analytics.api.support.MetricKey} actually finds the keys
 * {@link Metrics#redisKey()} writes, on a real server, with a real cursor. That is the one
 * integration between the streaming job and this API where a mistake is completely silent — no
 * exception, no log line, just an empty dashboard — so it is exercised end to end rather than
 * asserted against a mock that was written from the same assumption as the code.
 *
 * <p>The fixture is written with the same bytes the streaming job writes: {@code SETEX} of
 * {@code Metrics.redisKey()} to the contract's JSON. It also seeds a {@code stream:progress:*} key,
 * because the job writes those into the same database and the scan must skip them.
 *
 * <p>Named {@code *IT} so failsafe runs it and surefire does not; skipped unless
 * {@code -DskipITs=false} is passed, which keeps a Docker failure clearly distinct from a
 * compilation or unit-test failure.
 */
@SpringBootTest
@Testcontainers
class RedisMetricsIT {

    @Container
    private static final GenericContainer<?> REDIS =
            new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        // Hive is not part of this test and must not be needed for the context to start; that it
        // can be switched off independently is itself part of the design being verified.
        registry.add("analytics.hive.enabled", () -> "false");
    }

    @Autowired
    private StringRedisTemplate redis;

    @Autowired
    private RedisMetricsRepository repository;

    @Autowired
    private HotMetricsService service;

    private Instant window0;

    @BeforeEach
    void seed() {
        // KEYS, in a test, over a dozen keys, on a container nobody else is using. The API itself
        // must never do this (see RedisMetricsRepository); here it is the simplest correct reset.
        redis.delete(redis.keys("*"));
        window0 = Instant.now().truncatedTo(ChronoUnit.MINUTES).minus(Duration.ofMinutes(3));

        for (int i = 0; i < 3; i++) {
            Instant start = window0.plus(Duration.ofMinutes(i));
            write(metric(Metrics.DIMENSION_GLOBAL, Metrics.DIMENSION_GLOBAL, start,
                    1000, 100, "10000.00", false));
            write(metric(Metrics.DIMENSION_CATEGORY, "ELECTRONICS", start, 600, 60, "6000.00", i == 2));
            write(metric(Metrics.DIMENSION_CATEGORY, "BOOKS", start, 400, 40, "4000.00", false));
            write(metric(Metrics.DIMENSION_REGION, "AP_SOUTH", start, 1000, 100, "10000.00", false));
        }
        // A window well outside any sane lookback, to prove the time filter works.
        write(metric(Metrics.DIMENSION_CATEGORY, "BOOKS",
                window0.minus(Duration.ofDays(1)), 1, 1, "1.00", false));
        // Not a metrics key. The streaming job writes these into the same database.
        redis.opsForValue().set("stream:progress:hot-metrics", "{\"queryName\":\"hot-metrics\"}");
        // A metrics key whose value is not a valid document: must be skipped, not fatal.
        redis.opsForValue().set(
                Metrics.redisKey(Metrics.DIMENSION_CATEGORY, "CORRUPT", window0), "{ not json");
    }

    private static Metrics metric(String dimension, String value, Instant start,
                                  long events, long orders, String revenue, boolean anomaly) {
        return new Metrics(start, start.plus(Duration.ofMinutes(1)), dimension, value,
                events, orders, new BigDecimal(revenue), orders * 4, anomaly, Instant.now());
    }

    private void write(Metrics m) {
        // Exactly what RedisMetricsWriter does: SETEX of the canonical key to the contract's JSON.
        redis.opsForValue().set(m.redisKey(), MetricsCodec.toJson(m), Duration.ofHours(1));
    }

    @Test
    @DisplayName("SCAN finds every key the writer's key layout produces")
    void scanFindsWrittenKeys() {
        RedisMetricsRepository.ScanResult all = repository.scan(null, null, window0);

        // 3 windows x 4 slices. The day-old window, the progress key and the corrupt value are all
        // excluded, each for its own reason.
        assertEquals(12, all.metrics().size());
        assertEquals(1, all.malformed(), "the unparseable value should be counted, not thrown");
        assertFalse(all.truncated());
        assertTrue(all.keysScanned() >= 13);
    }

    @Test
    @DisplayName("a narrowed scan pattern returns only that slice")
    void scanNarrowsByPattern() {
        RedisMetricsRepository.ScanResult electronics =
                repository.scan(Metrics.DIMENSION_CATEGORY, "ELECTRONICS", window0);

        assertEquals(3, electronics.metrics().size());
        for (Metrics m : electronics.metrics()) {
            assertEquals("ELECTRONICS", m.dimensionValue());
        }
    }

    @Test
    @DisplayName("values survive the round trip with money at scale 2")
    void valuesRoundTrip() {
        Metrics one = repository.get(Metrics.redisKey(
                Metrics.DIMENSION_GLOBAL, Metrics.DIMENSION_GLOBAL, window0)).orElseThrow();

        assertEquals("10000.00", one.totalRevenue().toPlainString());
        assertEquals(100L, one.orderCount());
        assertEquals("100.00", one.averageOrderValue().toPlainString());
    }

    @Test
    @DisplayName("a key that is gone yields empty, not an exception")
    void missingKeyIsEmpty() {
        assertTrue(repository.get("metrics:CATEGORY:NOPE:1").isEmpty());
    }

    @Test
    @DisplayName("the service assembles real totals from real keys")
    void servesRealTotals() {
        Responses.RealtimeRevenue revenue = service.revenue(null, null, 30);

        assertEquals(DataStatus.OK, revenue.status());
        assertEquals("30000.00", revenue.total().totalRevenue().toPlainString());
        assertEquals(2, revenue.byCategory().size());
        assertEquals("ELECTRONICS", revenue.byCategory().get(0).dimensionValue());
        assertNotNull(revenue.freshness().newestWindowStart());
    }

    @Test
    @DisplayName("the anomaly flag written by the job surfaces on the alerts endpoint")
    void surfacesFlaggedWindows() {
        Responses.Alerts alerts = service.alerts(30, 50);

        assertEquals(1, alerts.alerts().size());
        assertEquals("ELECTRONICS", alerts.alerts().get(0).dimensionValue());
        assertEquals("ANOMALY", alerts.alerts().get(0).severity());
    }

    @Test
    @DisplayName("an empty Redis is NO_DATA with an explanation, not zeros")
    void emptyRedisIsHonest() {
        // KEYS, in a test, over a dozen keys, on a container nobody else is using. The API itself
        // must never do this (see RedisMetricsRepository); here it is the simplest correct reset.
        redis.delete(redis.keys("*"));

        Responses.RealtimeRevenue revenue = service.revenue(null, null, 30);

        assertEquals(DataStatus.NO_DATA, revenue.status());
        assertNull(revenue.total());
        assertTrue(revenue.message().contains("streaming job"), revenue.message());
    }

    @Test
    @DisplayName("keyspace notifications can be switched on at runtime against a stock redis:7 image")
    void canEnableKeyspaceNotifications() {
        // The premise of the WebSocket push: the compose file runs Redis with notifications off,
        // and the API turns on what it needs itself. If CONFIG SET were refused by this image, the
        // whole KEYSPACE mode would be unreachable and only the polling fallback would ever run.
        var factory = java.util.Objects.requireNonNull(redis.getConnectionFactory());
        try (var connection = factory.getConnection()) {
            connection.serverCommands().setConfig("notify-keyspace-events", "E$");
            java.util.Properties after = connection.serverCommands().getConfig("notify-keyspace-events");
            String value = after.getProperty("notify-keyspace-events", "");
            assertTrue(value.indexOf('E') >= 0 && value.indexOf('$') >= 0, "got '" + value + "'");
        }
    }
}
