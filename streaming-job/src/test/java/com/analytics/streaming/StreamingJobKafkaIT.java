package com.analytics.streaming;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.spark.api.java.function.VoidFunction2;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.OutputMode;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end check against a real Kafka broker: publish, consume with the Kafka source, parse,
 * window and aggregate.
 *
 * <p>This is the only test that exercises the Kafka connector itself, which is the part
 * {@link StreamingPipelineLocalTest} deliberately substitutes away: offsets, {@code earliest} vs
 * {@code latest}, the binary key/value columns and their casts, and the connector's interaction
 * with {@code Trigger.AvailableNow}.
 *
 * <p>Named {@code *IT} so failsafe runs it and surefire does not, and skipped unless
 * {@code -DskipITs=false} is passed. That separation is what keeps a Docker failure clearly
 * distinct from a compilation or logic failure in CI.
 */
@Testcontainers
class StreamingJobKafkaIT {

    /** Same image and same 4.1.x line as the rest of the project. KRaft mode, no Zookeeper. */
    @Container
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.1.2");

    private static final List<Row> CAPTURED = Collections.synchronizedList(new ArrayList<>());

    @TempDir
    Path tempDir;

    @Test
    @DisplayName("events published to Kafka are parsed, windowed and aggregated")
    void endToEnd() throws Exception {
        String topic = "it-events-" + UUID.randomUUID();

        publish(topic,
                SparkTestSupport.event("o-1", "u-1", 1, "100.00", "ELECTRONICS", "ORDER_CREATED",
                        "2026-08-14T10:15:10.000Z", "AP_SOUTH"),
                SparkTestSupport.event("o-1", "u-1", 1, "100.00", "ELECTRONICS", "PAYMENT_COMPLETED",
                        "2026-08-14T10:15:11.000Z", "AP_SOUTH"),
                SparkTestSupport.event("o-2", "u-2", 2, "50.25", "ELECTRONICS", "ORDER_CREATED",
                        "2026-08-14T10:15:30.000Z", "AP_SOUTH"),
                // A poison record in the middle of the batch: the query must survive it.
                "definitely not json",
                SparkTestSupport.event("o-3", "u-3", 1, "12.00", "BOOKS", "ORDER_CREATED",
                        "2026-08-14T10:16:05.000Z", "US_EAST"));

        SparkSession spark = SparkTestSupport.session();
        JobConfig config = SparkTestSupport.config(
                "--bootstrap-servers", KAFKA.getBootstrapServers(),
                "--topic", topic,
                // Only consulted because this query has no checkpoint yet. On a restart the
                // checkpoint's offsets win, which is what makes a restart resume rather than
                // replay the topic from the beginning.
                "--starting-offsets", "earliest");

        EventParser parser = new EventParser(config);
        MetricsCalculator calculator = new MetricsCalculator(config);

        Dataset<Row> decoded = parser.decode(parser.readStream(spark));
        Dataset<Row> aggregates = calculator.aggregate(
                calculator.withWatermark(EventParser.validEvents(decoded)));

        CAPTURED.clear();
        StreamingQuery query = aggregates.writeStream()
                .queryName("it-metrics")
                .outputMode(OutputMode.Update())
                .option("checkpointLocation", tempDir.resolve("checkpoint").toString())
                .trigger(Trigger.AvailableNow())
                .foreachBatch((VoidFunction2<Dataset<Row>, Long>) (batch, batchId) ->
                        CAPTURED.addAll(batch.collectAsList()))
                .start();

        assertTrue(query.awaitTermination(180_000L), "query did not finish within three minutes");
        assertFalse(CAPTURED.isEmpty(), "no aggregates were produced from the topic");

        assertEquals(new BigDecimal("150.25"),
                revenueOf("CATEGORY", "ELECTRONICS", "2026-08-14T10:15:00Z"));
        assertEquals(new BigDecimal("12.00"),
                revenueOf("CATEGORY", "BOOKS", "2026-08-14T10:16:00Z"));
        assertEquals(new BigDecimal("150.25"),
                revenueOf("REGION", "AP_SOUTH", "2026-08-14T10:15:00Z"));
    }

    private static void publish(String topic, String... values) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        try (Producer<String, String> producer = new KafkaProducer<>(props)) {
            int i = 0;
            for (String value : values) {
                // Keyed by order id, as the contract requires, so per-order events stay ordered.
                producer.send(new ProducerRecord<>(topic, "o-" + i++, value));
            }
            producer.flush();
        }
    }

    private static BigDecimal revenueOf(String dimension, String dimensionValue, String windowStart) {
        Instant expected = Instant.parse(windowStart);
        BigDecimal latest = null;
        for (Row row : new ArrayList<>(CAPTURED)) {
            if (dimension.equals(row.getAs(MetricsCalculator.DIMENSION))
                    && dimensionValue.equals(row.getAs(MetricsCalculator.DIMENSION_VALUE))
                    && expected.equals(EventSchema.toInstant(row.getAs(MetricsCalculator.WINDOW_START)))) {
                // Update mode can emit the same window more than once as it fills, so the last
                // emission for a window is the authoritative one.
                latest = row.<BigDecimal>getAs(MetricsCalculator.TOTAL_REVENUE)
                        .setScale(2, java.math.RoundingMode.UNNECESSARY);
            }
        }
        if (latest == null) {
            throw new AssertionError("no aggregate for " + dimension + "/" + dimensionValue
                    + " at " + windowStart + "; captured " + CAPTURED.size() + " rows");
        }
        return latest;
    }
}
