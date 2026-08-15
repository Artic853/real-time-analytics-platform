package com.analytics.streaming;

import com.analytics.common.Metrics;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs the real aggregation in a real (local) Spark, over a bounded batch.
 *
 * <p>Bounded rather than streaming on purpose: the aggregation and the watermark are separate
 * methods precisely so the arithmetic can be checked deterministically, without waiting on
 * triggers. The streaming behaviour that a batch cannot show, watermarking and windowed state, is
 * covered by {@link StreamingPipelineLocalTest}.
 */
class MetricsCalculatorTest {

    private static SparkSession spark;
    private static JobConfig config;

    private static final String W1 = "2026-08-14T10:15:10.000Z";
    private static final String W1_LATER = "2026-08-14T10:15:45.000Z";
    private static final String W2 = "2026-08-14T10:16:05.000Z";

    @BeforeAll
    static void setUp() {
        spark = SparkTestSupport.session();
        config = SparkTestSupport.config();
    }

    private static Dataset<Row> aggregateOf(List<String> rawEvents) {
        Dataset<Row> decoded = new EventParser(config).decode(SparkTestSupport.kafkaFrame(spark, rawEvents));
        return new MetricsCalculator(config).aggregate(EventParser.validEvents(decoded));
    }

    private static Map<String, Row> byKey(Dataset<Row> aggregates) {
        Map<String, Row> rows = new HashMap<>();
        for (Row row : aggregates.collectAsList()) {
            String key = row.getAs(MetricsCalculator.DIMENSION) + "|"
                    + row.getAs(MetricsCalculator.DIMENSION_VALUE) + "|"
                    + EventSchema.toInstant(row.getAs(MetricsCalculator.WINDOW_START));
            rows.put(key, row);
        }
        return rows;
    }

    @Test
    @DisplayName("only ORDER_CREATED contributes revenue, so a paid order is not counted twice")
    void paymentCompletedDoesNotDoubleRevenue() {
        // The single most dangerous bug this system can have: PAYMENT_COMPLETED repeats the amount
        // of an order that was already counted, and a doubled revenue figure looks entirely
        // plausible on a dashboard.
        Dataset<Row> aggregates = aggregateOf(List.of(
                SparkTestSupport.event("o-1", "u-1", 1, "100.00", "ELECTRONICS", "ORDER_CREATED", W1, "AP_SOUTH"),
                SparkTestSupport.event("o-1", "u-1", 1, "100.00", "ELECTRONICS", "PAYMENT_COMPLETED", W1_LATER, "AP_SOUTH"),
                SparkTestSupport.event("o-1", "u-1", 1, "0.00", "ELECTRONICS", "ORDER_SHIPPED", W1_LATER, "AP_SOUTH")));

        Row row = byKey(aggregates).get("CATEGORY|ELECTRONICS|2026-08-14T10:15:00Z");
        assertNotNull(row, "expected a CATEGORY/ELECTRONICS aggregate for the 10:15 window");

        assertEquals(new BigDecimal("100.00"),
                row.<BigDecimal>getAs(MetricsCalculator.TOTAL_REVENUE)
                        .setScale(2, java.math.RoundingMode.UNNECESSARY));
        assertEquals(3L, row.<Number>getAs(MetricsCalculator.EVENT_COUNT).longValue());
        assertEquals(1L, row.<Number>getAs(MetricsCalculator.ORDER_COUNT).longValue());
    }

    @Test
    @DisplayName("one pass produces category, region and global slices of the same events")
    void allThreeDimensionsFromOneAggregation() {
        Dataset<Row> aggregates = aggregateOf(List.of(
                SparkTestSupport.event("o-1", "u-1", 1, "100.00", "ELECTRONICS", "ORDER_CREATED", W1, "AP_SOUTH"),
                SparkTestSupport.event("o-2", "u-2", 1, "40.00", "BOOKS", "ORDER_CREATED", W1, "US_EAST")));

        Map<String, Row> rows = byKey(aggregates);
        String window = "2026-08-14T10:15:00Z";

        assertEquals(new BigDecimal("100.00"), revenue(rows, "CATEGORY|ELECTRONICS|" + window));
        assertEquals(new BigDecimal("40.00"), revenue(rows, "CATEGORY|BOOKS|" + window));
        assertEquals(new BigDecimal("100.00"), revenue(rows, "REGION|AP_SOUTH|" + window));
        assertEquals(new BigDecimal("40.00"), revenue(rows, "REGION|US_EAST|" + window));
        assertEquals(new BigDecimal("140.00"), revenue(rows, "GLOBAL|GLOBAL|" + window));

        // Two categories, two regions and one global slice, from a single aggregation.
        assertEquals(5, rows.size());
    }

    @Test
    @DisplayName("events land in the window their event time falls in, not the one they arrived in")
    void windowsFollowEventTime() {
        Dataset<Row> aggregates = aggregateOf(List.of(
                SparkTestSupport.event("o-1", "u-1", 1, "10.00", "BOOKS", "ORDER_CREATED", W1, "US_EAST"),
                SparkTestSupport.event("o-2", "u-2", 1, "20.00", "BOOKS", "ORDER_CREATED", W2, "US_EAST")));

        Map<String, Row> rows = byKey(aggregates);
        // Both records carry the same Kafka ingestion timestamp; only their event times differ.
        assertEquals(new BigDecimal("10.00"), revenue(rows, "CATEGORY|BOOKS|2026-08-14T10:15:00Z"));
        assertEquals(new BigDecimal("20.00"), revenue(rows, "CATEGORY|BOOKS|2026-08-14T10:16:00Z"));

        Row first = rows.get("CATEGORY|BOOKS|2026-08-14T10:15:00Z");
        assertEquals(Instant.parse("2026-08-14T10:16:00Z"),
                EventSchema.toInstant(first.getAs(MetricsCalculator.WINDOW_END)));
    }

    @Test
    @DisplayName("the funnel counts views, carts and orders and derives the ratios")
    void conversionFunnel() {
        Dataset<Row> aggregates = aggregateOf(List.of(
                SparkTestSupport.event("o-1", "u-1", 1, "0.00", "FASHION", "PRODUCT_VIEWED", W1, "EU_WEST"),
                SparkTestSupport.event("o-2", "u-2", 1, "0.00", "FASHION", "PRODUCT_VIEWED", W1, "EU_WEST"),
                SparkTestSupport.event("o-3", "u-3", 1, "0.00", "FASHION", "PRODUCT_VIEWED", W1, "EU_WEST"),
                SparkTestSupport.event("o-4", "u-1", 1, "0.00", "FASHION", "PRODUCT_VIEWED", W1, "EU_WEST"),
                SparkTestSupport.event("o-5", "u-1", 1, "0.00", "FASHION", "CART_ADDED", W1, "EU_WEST"),
                SparkTestSupport.event("o-6", "u-2", 1, "0.00", "FASHION", "CART_ADDED", W1, "EU_WEST"),
                SparkTestSupport.event("o-7", "u-1", 1, "60.00", "FASHION", "ORDER_CREATED", W1, "EU_WEST")));

        Row row = byKey(aggregates).get("CATEGORY|FASHION|2026-08-14T10:15:00Z");
        assertNotNull(row);

        assertEquals(4L, row.<Number>getAs(MetricsCalculator.VIEWED_COUNT).longValue());
        assertEquals(2L, row.<Number>getAs(MetricsCalculator.CART_COUNT).longValue());
        assertEquals(1L, row.<Number>getAs(MetricsCalculator.ORDER_COUNT).longValue());
        assertEquals(0.5, row.<Double>getAs(MetricsCalculator.VIEW_TO_CART_RATE), 1e-9);
        assertEquals(0.5, row.<Double>getAs(MetricsCalculator.CART_TO_ORDER_RATE), 1e-9);
        assertEquals(0.25, row.<Double>getAs(MetricsCalculator.VIEW_TO_ORDER_RATE), 1e-9);
        // Three distinct users acted in the window.
        assertEquals(3L, row.<Number>getAs(MetricsCalculator.UNIQUE_USERS).longValue());
    }

    @Test
    @DisplayName("a window with no orders reports zero rather than a division by zero")
    void emptyFunnelStagesDoNotBlowUp() {
        Dataset<Row> aggregates = aggregateOf(List.of(
                SparkTestSupport.event("o-1", "u-1", 1, "0.00", "GROCERY", "PRODUCT_VIEWED", W1, "US_WEST")));

        Row row = byKey(aggregates).get("CATEGORY|GROCERY|2026-08-14T10:15:00Z");
        assertNotNull(row);
        assertEquals(0.0, row.<Double>getAs(MetricsCalculator.CART_TO_ORDER_RATE), 1e-9);
        assertEquals(BigDecimal.ZERO.setScale(2),
                row.<BigDecimal>getAs(MetricsCalculator.AVG_ORDER_VALUE).setScale(2));
    }

    @Test
    @DisplayName("aggregate rows convert into contract-shaped Metrics")
    void convertsToMetrics() {
        Dataset<Row> aggregates = aggregateOf(List.of(
                SparkTestSupport.event("o-1", "u-1", 2, "125.50", "SPORTS", "ORDER_CREATED", W1, "AP_SOUTHEAST"),
                SparkTestSupport.event("o-2", "u-2", 1, "24.50", "SPORTS", "ORDER_CREATED", W1, "AP_SOUTHEAST")));

        Row row = byKey(aggregates).get("CATEGORY|SPORTS|2026-08-14T10:15:00Z");
        Instant generatedAt = Instant.parse("2026-08-14T10:16:02.418Z");
        Metrics metrics = MetricsCalculator.toMetrics(row, false, generatedAt);

        assertEquals(Instant.parse("2026-08-14T10:15:00Z"), metrics.windowStart());
        assertEquals(Instant.parse("2026-08-14T10:16:00Z"), metrics.windowEnd());
        assertEquals(Metrics.DIMENSION_CATEGORY, metrics.dimension());
        assertEquals("SPORTS", metrics.dimensionValue());
        assertEquals(2L, metrics.eventCount());
        assertEquals(2L, metrics.orderCount());
        assertEquals(new BigDecimal("150.00"), metrics.totalRevenue());
        assertEquals(new BigDecimal("75.00"), metrics.averageOrderValue());
        assertFalse(metrics.anomaly());
        assertEquals(generatedAt, metrics.generatedAt());
        assertEquals("metrics:CATEGORY:SPORTS:" + Instant.parse("2026-08-14T10:15:00Z").toEpochMilli(),
                metrics.redisKey());

        assertTrue(MetricsCalculator.withAnomaly(metrics, true).anomaly());
        assertFalse(MetricsCalculator.withAnomaly(metrics, false).anomaly());
    }

    private static BigDecimal revenue(Map<String, Row> rows, String key) {
        Row row = rows.get(key);
        assertNotNull(row, "missing aggregate " + key);
        return row.<BigDecimal>getAs(MetricsCalculator.TOTAL_REVENUE).setScale(2, java.math.RoundingMode.UNNECESSARY);
    }
}
