package com.analytics.streaming;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Shared plumbing for the local-mode Spark tests.
 *
 * <p>These tests run a real SparkSession in {@code local[2]}, which is slow by unit test standards
 * (seconds, not milliseconds) but is the only way to check that an expression tree actually
 * analyses and produces the numbers claimed. They need the JVM module options in this module's
 * surefire configuration; without them Spark cannot reach into {@code java.base} and fails at
 * session creation.
 */
final class SparkTestSupport {

    /** Kafka's own source schema, as documented in the Structured Streaming Kafka integration. */
    static final StructType KAFKA_SCHEMA = new StructType()
            .add("key", DataTypes.StringType)
            .add("value", DataTypes.StringType)
            .add("topic", DataTypes.StringType)
            .add("partition", DataTypes.IntegerType)
            .add("offset", DataTypes.LongType)
            .add("timestamp", DataTypes.TimestampType);

    private static SparkSession session;

    private SparkTestSupport() {
    }

    /**
     * A shared local session.
     *
     * <p>Shared rather than per-test because starting a SparkSession costs seconds and the tests
     * do not mutate session state beyond registering the job's UDFs, which is idempotent.
     *
     * @return the session
     */
    static synchronized SparkSession session() {
        if (session == null) {
            session = SparkSession.builder()
                    .master("local[2]")
                    .appName("streaming-job-tests")
                    // Event-time windows are computed in the session time zone. Pinning it to UTC
                    // keeps the assertions below true regardless of where CI happens to run.
                    .config("spark.sql.session.timeZone", "UTC")
                    // Two shuffle partitions, not two hundred: the default turns every tiny test
                    // aggregation into 200 tasks.
                    .config("spark.sql.shuffle.partitions", "2")
                    .config("spark.ui.enabled", "false")
                    .getOrCreate();
            EventSchema.registerUdfs(session);
        }
        return session;
    }

    /** A configuration suitable for a local test: no Hive, one minute windows. */
    static JobConfig config(String... extraArgs) {
        List<String> args = new ArrayList<>(List.of("--hive", "false", "--window", "1 minute"));
        args.addAll(List.of(extraArgs));
        return JobConfig.parse(args.toArray(new String[0]), Map.of());
    }

    /**
     * Builds a DataFrame shaped exactly like the Kafka source, so {@link EventParser#decode} can
     * be exercised without a broker.
     *
     * @param spark  the session
     * @param values the raw record values, one per row
     * @return the Kafka-shaped frame
     */
    static Dataset<Row> kafkaFrame(SparkSession spark, List<String> values) {
        List<Row> rows = new ArrayList<>(values.size());
        long offset = 0;
        for (String value : values) {
            rows.add(RowFactory.create(
                    "key-" + offset,
                    value,
                    "ecommerce.events",
                    0,
                    offset,
                    Timestamp.from(Instant.parse("2026-08-14T10:16:10.000Z"))));
            offset++;
        }
        return spark.createDataFrame(rows, KAFKA_SCHEMA);
    }

    /**
     * One event in the exact wire format {@code OrderEventJson} produces.
     *
     * <p>Written out by hand rather than generated, so a change to the contract shows up here as a
     * failing test rather than as two encoders agreeing with each other and both being wrong.
     */
    static String event(String orderId,
                        String userId,
                        int quantity,
                        String amount,
                        String category,
                        String eventType,
                        String timestamp,
                        String region) {
        return String.format(Locale.ROOT,
                "{\"orderId\":\"%s\",\"userId\":\"%s\",\"productId\":\"p-0001\",\"quantity\":%d,"
                        + "\"amount\":%s,\"category\":\"%s\",\"eventType\":\"%s\","
                        + "\"timestamp\":\"%s\",\"region\":\"%s\"}",
                orderId, userId, quantity, amount, category, eventType, timestamp, region);
    }
}
