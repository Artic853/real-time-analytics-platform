package com.analytics.producer;

import com.analytics.common.EventType;
import com.analytics.common.OrderEvent;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventGeneratorTest {

    private static final Instant NOW = Instant.parse("2026-08-14T10:15:30.123Z");
    private static final int SAMPLE = 20_000;

    @Test
    @DisplayName("every generated event satisfies the OrderEvent contract")
    void generatesValidEvents() {
        EventGenerator gen = new EventGenerator(1L);
        Set<String> categories = Set.of(EventGenerator.CATEGORIES);
        Set<String> regions = Set.of(EventGenerator.REGIONS);

        for (int i = 0; i < 5_000; i++) {
            OrderEvent e = gen.next(NOW, null, 1.0);

            assertTrue(e.quantity() > 0, "quantity must be positive");
            assertTrue(e.amount().signum() >= 0, "amount must be non-negative");
            assertEquals(2, e.amount().scale(), "amount must be at money scale");
            assertTrue(categories.contains(e.category()), "unexpected category " + e.category());
            assertTrue(regions.contains(e.region()), "unexpected region " + e.region());
            assertTrue(e.orderId().startsWith("o-"));
            assertTrue(e.userId().startsWith("u-"));
            assertTrue(e.productId().startsWith("p-"));
            assertEquals(NOW, e.timestamp());
        }
    }

    @Test
    @DisplayName("the same seed reproduces the same stream exactly")
    void isReproducible() {
        EventGenerator a = new EventGenerator(12345L);
        EventGenerator b = new EventGenerator(12345L);

        for (int i = 0; i < 500; i++) {
            OrderEvent ea = a.next(NOW, null, 1.0);
            OrderEvent eb = b.next(NOW, null, 1.0);
            // orderId is a random UUID, so compare everything else.
            assertEquals(eb.userId(), ea.userId());
            assertEquals(eb.productId(), ea.productId());
            assertEquals(eb.category(), ea.category());
            assertEquals(eb.eventType(), ea.eventType());
            assertEquals(eb.amount(), ea.amount());
            assertEquals(eb.quantity(), ea.quantity());
        }
    }

    @Test
    @DisplayName("different seeds produce different streams")
    void differentSeedsDiffer() {
        EventGenerator a = new EventGenerator(1L);
        EventGenerator b = new EventGenerator(2L);

        StringBuilder sa = new StringBuilder();
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 100; i++) {
            sa.append(a.next(NOW, null, 1.0).productId());
            sb.append(b.next(NOW, null, 1.0).productId());
        }
        assertNotEquals(sb.toString(), sa.toString());
    }

    @Test
    @DisplayName("product popularity is Zipfian: the head vastly outsells the tail")
    void productPopularityIsZipfian() {
        EventGenerator gen = new EventGenerator(7L);
        Map<String, Integer> counts = new HashMap<>();
        for (int i = 0; i < SAMPLE; i++) {
            counts.merge(gen.next(NOW, null, 1.0).productId(), 1, Integer::sum);
        }

        int head = counts.getOrDefault("p-0000", 0);
        int rank10 = counts.getOrDefault("p-0009", 0);
        int tail = counts.getOrDefault("p-0499", 0);

        assertTrue(head > rank10, "rank 1 should outsell rank 10, got " + head + " vs " + rank10);
        assertTrue(head > tail * 5,
                "rank 1 should vastly outsell the tail, got " + head + " vs " + tail);
        // A uniform distribution over 500 products would give ~40 for every product.
        assertTrue(head > 2 * (SAMPLE / EventGenerator.PRODUCT_COUNT),
                "head should be well above the uniform expectation");
    }

    @Test
    @DisplayName("event types follow a funnel: views dominate, orders are comparatively rare")
    void eventTypesFollowAFunnel() {
        EventGenerator gen = new EventGenerator(11L);
        Map<EventType, Integer> counts = new HashMap<>();
        for (int i = 0; i < SAMPLE; i++) {
            counts.merge(gen.next(NOW, null, 1.0).eventType(), 1, Integer::sum);
        }

        for (EventType t : EventType.values()) {
            assertTrue(counts.getOrDefault(t, 0) > 0, t + " should occur at least once");
        }
        assertTrue(counts.get(EventType.PRODUCT_VIEWED) > counts.get(EventType.CART_ADDED),
                "views should outnumber cart adds");
        assertTrue(counts.get(EventType.CART_ADDED) > counts.get(EventType.ORDER_CREATED),
                "cart adds should outnumber orders");
        assertTrue(counts.get(EventType.ORDER_CREATED) > counts.get(EventType.ORDER_CANCELLED),
                "orders should outnumber cancellations");
    }

    @Test
    @DisplayName("only revenue-bearing and payment events carry money")
    void nonMonetaryEventsCarryZero() {
        EventGenerator gen = new EventGenerator(3L);
        for (int i = 0; i < 5_000; i++) {
            OrderEvent e = gen.next(NOW, null, 1.0);
            if (e.eventType() == EventType.PRODUCT_VIEWED || e.eventType() == EventType.CART_ADDED) {
                assertEquals(0, e.amount().signum(), e.eventType() + " must carry no money");
            }
        }
    }

    @Test
    @DisplayName("order amounts are right-skewed: the mean exceeds the median")
    void amountsAreRightSkewed() {
        EventGenerator gen = new EventGenerator(5L);
        java.util.List<BigDecimal> amounts = new java.util.ArrayList<>();
        while (amounts.size() < 5_000) {
            OrderEvent e = gen.next(NOW, null, 1.0);
            if (e.eventType() == EventType.ORDER_CREATED && e.category().equals("ELECTRONICS")) {
                amounts.add(e.amount());
            }
        }
        java.util.Collections.sort(amounts);

        BigDecimal median = amounts.get(amounts.size() / 2);
        BigDecimal sum = amounts.stream().reduce(BigDecimal.ZERO, BigDecimal::add);
        BigDecimal mean = sum.divide(BigDecimal.valueOf(amounts.size()), 2, java.math.RoundingMode.HALF_UP);

        assertTrue(mean.compareTo(median) > 0,
                "log-normal amounts should have mean > median, got mean=" + mean + " median=" + median);
        assertTrue(amounts.get(0).signum() > 0, "all order amounts should be strictly positive");
    }

    @Test
    @DisplayName("burst mode materially spikes both volume and revenue of the target category")
    void burstProducesDetectableAnomaly() {
        String target = "ELECTRONICS";
        double multiplier = 12.0;

        long baselineCount = 0;
        BigDecimal baselineRevenue = BigDecimal.ZERO;
        EventGenerator calm = new EventGenerator(21L);
        for (int i = 0; i < SAMPLE; i++) {
            OrderEvent e = calm.next(NOW, null, multiplier);
            if (e.category().equals(target)) {
                baselineCount++;
                baselineRevenue = baselineRevenue.add(e.revenueContribution());
            }
        }

        long burstCount = 0;
        BigDecimal burstRevenue = BigDecimal.ZERO;
        EventGenerator spiking = new EventGenerator(21L);
        for (int i = 0; i < SAMPLE; i++) {
            OrderEvent e = spiking.next(NOW, target, multiplier);
            if (e.category().equals(target)) {
                burstCount++;
                burstRevenue = burstRevenue.add(e.revenueContribution());
            }
        }

        assertTrue(burstCount > baselineCount * 2,
                "burst should sharply raise volume: baseline=" + baselineCount + " burst=" + burstCount);
        assertTrue(burstRevenue.compareTo(baselineRevenue.multiply(BigDecimal.valueOf(3))) > 0,
                "burst should sharply raise revenue: baseline=" + baselineRevenue + " burst=" + burstRevenue);
    }

    @Test
    @DisplayName("burst mode leaves other categories alone, so the anomaly is localised")
    void burstDoesNotInflateOtherCategories() {
        String target = "ELECTRONICS";
        EventGenerator spiking = new EventGenerator(31L);

        Set<String> seenOther = new HashSet<>();
        for (int i = 0; i < SAMPLE; i++) {
            OrderEvent e = spiking.next(NOW, target, 12.0);
            if (!e.category().equals(target)) {
                seenOther.add(e.category());
            }
        }
        assertEquals(EventGenerator.CATEGORIES.length - 1, seenOther.size(),
                "every non-target category should still appear during a burst");
    }

    @Test
    @DisplayName("category membership check matches the published catalogue")
    void knownCategories() {
        for (String c : EventGenerator.CATEGORIES) {
            assertTrue(EventGenerator.isKnownCategory(c));
        }
        assertTrue(!EventGenerator.isKnownCategory("TOYS"));
        assertTrue(!EventGenerator.isKnownCategory("electronics"), "check is case sensitive by contract");
    }
}
