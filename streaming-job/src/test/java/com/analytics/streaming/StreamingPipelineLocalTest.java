package com.analytics.streaming;

import org.apache.spark.api.java.function.VoidFunction2;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.OutputMode;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs the whole pipeline as an actual streaming query in local mode: source, watermark, windowed
 * aggregation, {@code foreachBatch}.
 *
 * <p>The source is the file source rather than Kafka, which keeps the test hermetic (no broker, no
 * Docker) while still exercising the parts a batch {@code Dataset} cannot: the streaming planner,
 * the watermark, the state store and the micro-batch callback. {@code Trigger.AvailableNow} makes
 * it deterministic: the query processes everything present and then stops, so there is no sleeping
 * on wall-clock timers and no flakiness on a loaded CI runner.
 *
 * <p>The file layout is Kafka's own schema, so {@link EventParser#decode(Dataset)} sees exactly
 * the columns it sees in production. What is <b>not</b> covered here is the Kafka source itself:
 * offsets, partition assignment and the connector's own semantics. That needs a real broker and
 * lives in {@code StreamingJobKafkaIT}.
 */
class StreamingPipelineLocalTest {

    private static final List<Row> CAPTURED = Collections.synchronizedList(new ArrayList<>());

    private static SparkSession spark;
    private static JobConfig config;

    @TempDir
    Path tempDir;

    @BeforeAll
    static void setUpAll() {
        spark = SparkTestSupport.session();
        config = SparkTestSupport.config();
    }

    @BeforeEach
    void reset() {
        CAPTURED.clear();
    }

    @Test
    @DisplayName("a real streaming query windows on event time and aggregates by dimension")
    void windowedAggregationOverAStream() throws Exception {
        writeRecords(
                SparkTestSupport.event("o-1", "u-1", 1, "100.00", "ELECTRONICS", "ORDER_CREATED",
                        "2026-08-14T10:15:10.000Z", "AP_SOUTH"),
                SparkTestSupport.event("o-1", "u-1", 1, "100.00", "ELECTRONICS", "PAYMENT_COMPLETED",
                        "2026-08-14T10:15:12.000Z", "AP_SOUTH"),
                SparkTestSupport.event("o-2", "u-2", 1, "25.50", "ELECTRONICS", "ORDER_CREATED",
                        "2026-08-14T10:15:40.000Z", "AP_SOUTH"),
                SparkTestSupport.event("o-3", "u-3", 1, "10.00", "BOOKS", "ORDER_CREATED",
                        "2026-08-14T10:16:01.000Z", "US_EAST"));

        MetricsCalculator calculator = new MetricsCalculator(config);
        Dataset<Row> events = EventParser.validEvents(new EventParser(config).decode(sourceStream()));
        Dataset<Row> aggregates = calculator.aggregate(calculator.withWatermark(events));

        runToCompletion(aggregates, OutputMode.Update(), "metrics-test");

        BigDecimal electronics = revenueOf("CATEGORY", "ELECTRONICS", "2026-08-14T10:15:00Z");
        BigDecimal books = revenueOf("CATEGORY", "BOOKS", "2026-08-14T10:16:00Z");
        BigDecimal globalFirstWindow = revenueOf("GLOBAL", "GLOBAL", "2026-08-14T10:15:00Z");

        // 100.00 + 25.50, with PAYMENT_COMPLETED contributing nothing.
        assertEquals(new BigDecimal("125.50"), electronics);
        assertEquals(new BigDecimal("10.00"), books);
        assertEquals(new BigDecimal("125.50"), globalFirstWindow);
    }

    @Test
    @DisplayName("malformed records are dead-lettered with a reason instead of killing the query")
    void malformedRecordsAreRoutedNotFatal() throws Exception {
        writeRecords(
                SparkTestSupport.event("o-1", "u-1", 1, "100.00", "ELECTRONICS", "ORDER_CREATED",
                        "2026-08-14T10:15:10.000Z", "AP_SOUTH"),
                "this is not JSON at all",
                "{\"orderId\":\"o-2\",\"userId\":\"u-2\"}",
                SparkTestSupport.event("o-3", "u-3", 1, "5.00", "BOOKS", "ORDER_REFUNDED",
                        "2026-08-14T10:15:20.000Z", "US_EAST"),
                SparkTestSupport.event("o-4", "u-4", 0, "5.00", "BOOKS", "ORDER_CREATED",
                        "2026-08-14T10:15:30.000Z", "US_EAST"));

        Dataset<Row> decoded = new EventParser(config).decode(sourceStream());
        runToCompletion(EventParser.invalidRecords(decoded), OutputMode.Append(), "dlq-test");

        List<Row> rejected = new ArrayList<>(CAPTURED);
        assertEquals(4, rejected.size(), "four of the five records violate the contract");

        List<String> reasons = new ArrayList<>();
        for (Row row : rejected) {
            reasons.add(row.getAs(EventSchema.INVALID_REASON_COLUMN));
            // The original bytes are kept, so the record can be replayed once the producer is fixed.
            assertFalse(((String) row.getAs(EventSchema.RAW_VALUE_COLUMN)).isEmpty());
        }

        assertTrue(reasons.contains("unparseable JSON or schema mismatch"), reasons.toString());
        assertTrue(reasons.stream().anyMatch(r -> r.startsWith("unknown eventType")), reasons.toString());
        assertTrue(reasons.contains("non-positive quantity"), reasons.toString());
        assertTrue(reasons.stream().anyMatch(r -> r.startsWith("missing ")), reasons.toString());
    }

    @Test
    @DisplayName("valid records survive a batch that also contains poison")
    void oneBadMessageDoesNotStopTheStream() throws Exception {
        writeRecords(
                "}{ not json",
                SparkTestSupport.event("o-1", "u-1", 1, "42.00", "GROCERY", "ORDER_CREATED",
                        "2026-08-14T10:15:10.000Z", "US_WEST"),
                "{\"orderId\":null}");

        MetricsCalculator calculator = new MetricsCalculator(config);
        Dataset<Row> events = EventParser.validEvents(new EventParser(config).decode(sourceStream()));
        runToCompletion(calculator.aggregate(calculator.withWatermark(events)),
                OutputMode.Update(), "mixed-test");

        // The query ran to completion rather than dying on the first bad record, and the good
        // record still made it into the aggregate. This is the entire argument against FAILFAST.
        assertEquals(new BigDecimal("42.00"), revenueOf("CATEGORY", "GROCERY", "2026-08-14T10:15:00Z"));
    }

    private Dataset<Row> sourceStream() {
        return spark.readStream()
                .schema(SparkTestSupport.KAFKA_SCHEMA)
                .json(tempDir.resolve("input").toString());
    }

    private void runToCompletion(Dataset<Row> stream, OutputMode mode, String name) throws Exception {
        StreamingQuery query = stream.writeStream()
                .queryName(name)
                .outputMode(mode)
                .option("checkpointLocation", tempDir.resolve("checkpoint-" + name).toString())
                // Processes everything currently available and then stops, which is what makes
                // this test deterministic instead of a race against a processing-time trigger.
                .trigger(Trigger.AvailableNow())
                .foreachBatch((VoidFunction2<Dataset<Row>, Long>) (batch, batchId) ->
                        CAPTURED.addAll(batch.collectAsList()))
                .start();

        assertTrue(query.awaitTermination(120_000L), "query did not finish within two minutes");
    }

    /**
     * Writes one file of Kafka-shaped records. The event JSON goes into the {@code value} column
     * as a string, exactly as it arrives from the broker.
     */
    private void writeRecords(String... values) throws IOException {
        Path dir = tempDir.resolve("input");
        Files.createDirectories(dir);

        StringBuilder sb = new StringBuilder();
        long offset = 0;
        for (String value : values) {
            sb.append("{\"key\":\"k-").append(offset).append("\",\"value\":\"")
                    .append(jsonEscape(value))
                    .append("\",\"topic\":\"ecommerce.events\",\"partition\":0,\"offset\":").append(offset)
                    .append(",\"timestamp\":\"2026-08-14T10:16:10.000Z\"}")
                    .append('\n');
            offset++;
        }
        Files.writeString(dir.resolve("records.json"), sb.toString(), StandardCharsets.UTF_8);
    }

    private static String jsonEscape(String value) {
        StringBuilder sb = new StringBuilder();
        MetricsJson.escape(sb, value);
        return sb.toString();
    }

    private static BigDecimal revenueOf(String dimension, String dimensionValue, String windowStart) {
        Instant expected = Instant.parse(windowStart);
        for (Row row : new ArrayList<>(CAPTURED)) {
            if (dimension.equals(row.getAs(MetricsCalculator.DIMENSION))
                    && dimensionValue.equals(row.getAs(MetricsCalculator.DIMENSION_VALUE))
                    && expected.equals(EventSchema.toInstant(row.getAs(MetricsCalculator.WINDOW_START)))) {
                return row.<BigDecimal>getAs(MetricsCalculator.TOTAL_REVENUE)
                        .setScale(2, java.math.RoundingMode.UNNECESSARY);
            }
        }
        throw new AssertionError("no aggregate for " + dimension + "/" + dimensionValue + " at " + windowStart);
    }
}
