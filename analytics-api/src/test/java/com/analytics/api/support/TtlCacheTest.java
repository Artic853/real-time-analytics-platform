package com.analytics.api.support;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Expiry, single flight and failure behaviour, driven by an injected clock rather than by sleeping.
 */
class TtlCacheTest {

    @Test
    @DisplayName("a value is served from the cache until its ttl passes")
    void expiresOnTime() {
        Instant[] clock = {Instant.parse("2026-08-14T00:00:00Z")};
        TtlCache<String> cache = new TtlCache<>(Duration.ofSeconds(30), 10, () -> clock[0]);
        AtomicInteger loads = new AtomicInteger();

        assertEquals("v1", cache.get("k", () -> "v" + loads.incrementAndGet()));
        assertEquals("v1", cache.get("k", () -> "v" + loads.incrementAndGet()));
        assertEquals(1, loads.get());

        clock[0] = clock[0].plusSeconds(29);
        assertEquals("v1", cache.get("k", () -> "v" + loads.incrementAndGet()));

        clock[0] = clock[0].plusSeconds(2);
        assertEquals("v2", cache.get("k", () -> "v" + loads.incrementAndGet()));
        assertEquals(2, loads.get());
    }

    @Test
    @DisplayName("a failed load is not cached, so one hiccup is not replayed for a whole ttl")
    void doesNotCacheFailures() {
        TtlCache<String> cache = new TtlCache<>(Duration.ofMinutes(5), 10);
        assertThrows(IllegalStateException.class, () -> cache.get("k", () -> {
            throw new IllegalStateException("hive down");
        }));
        assertTrue(cache.peek("k").isEmpty());
        assertEquals("recovered", cache.get("k", () -> "recovered"));
    }

    @Test
    @DisplayName("concurrent callers for one key run the loader once")
    void singleFlights() throws Exception {
        TtlCache<String> cache = new TtlCache<>(Duration.ofMinutes(5), 10);
        AtomicInteger loads = new AtomicInteger();
        int threads = 8;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            for (int i = 0; i < threads; i++) {
                pool.submit(() -> {
                    ready.countDown();
                    go.await();
                    return cache.get("hot", () -> {
                        loads.incrementAndGet();
                        return "value";
                    });
                });
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            go.countDown();
            pool.shutdown();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }
        // The point of loading inside compute(): a cold cache and a slow backend arrive together,
        // and a get-then-load cache would fire eight identical Hive queries at exactly that moment.
        assertEquals(1, loads.get());
    }

    @Test
    @DisplayName("the entry bound is enforced")
    void boundsEntries() {
        TtlCache<String> cache = new TtlCache<>(Duration.ofMinutes(5), 3);
        for (int i = 0; i < 10; i++) {
            cache.get("k" + i, () -> "v");
        }
        assertTrue(cache.stats().get("size") <= 3L, "size was " + cache.stats().get("size"));
    }

    @Test
    @DisplayName("peek never loads")
    void peekDoesNotLoad() {
        TtlCache<String> cache = new TtlCache<>(Duration.ofMinutes(5), 10);
        assertTrue(cache.peek("absent").isEmpty());
        cache.get("present", () -> "v");
        assertEquals("v", cache.peek("present").orElseThrow());
    }

    @Test
    @DisplayName("a non-positive ttl or bound is rejected at construction")
    void validatesConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> new TtlCache<String>(Duration.ZERO, 10));
        assertThrows(IllegalArgumentException.class,
                () -> new TtlCache<String>(Duration.ofSeconds(-1), 10));
        assertThrows(IllegalArgumentException.class,
                () -> new TtlCache<String>(Duration.ofSeconds(1), 0));
    }
}
