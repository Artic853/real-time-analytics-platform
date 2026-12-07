package com.analytics.streaming;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.streaming.DataStreamReader;
import org.apache.spark.sql.types.DataTypes;

import java.io.Serializable;
import java.util.Objects;

/**
 * Reads the Kafka topic and turns raw bytes into validated events, without ever letting one bad
 * message stop the stream.
 *
 * <h2>Malformed records</h2>
 * {@code docs/EVENT_SCHEMA.md} recommends {@code FAILFAST} parsing over {@code PERMISSIVE}, and
 * its reasoning is right: permissive parsing turns a schema violation into a row of silent nulls
 * that quietly corrupts the aggregates. This class takes the same position by a different route,
 * because {@code FAILFAST} inside a 24/7 stream means one malformed byte sequence from any
 * producer, ever, terminates the query and keeps terminating it on every restart, since the
 * offending offset is replayed each time. That is a poison pill, not a safety feature.
 *
 * <p>So: parse permissively, then <b>validate explicitly</b> and route failures to a dead-letter
 * path with the reason and the original bytes attached. Nulls never reach an aggregate, which is
 * the property {@code FAILFAST} was protecting, and a bad message costs one dead-letter row
 * instead of an outage. The rejected records are kept, counted, and can be replayed once the
 * producer is fixed.
 *
 * <h2>Ingestion time is kept alongside event time</h2>
 * Kafka's own record timestamp is carried through as {@link EventSchema#INGEST_TIME}. Keeping
 * both is what makes it possible to distinguish "the producer's clock is wrong" from "the
 * pipeline is behind": {@code ingest_time - event_time} is producer-to-broker delay, and
 * {@code now - event_time} is the end-to-end lag the dashboard shows.
 */
public final class EventParser implements Serializable {

    private static final long serialVersionUID = 1L;

    private final JobConfig config;

    /**
     * Creates a parser.
     *
     * @param config the resolved job configuration
     */
    public EventParser(JobConfig config) {
        this.config = Objects.requireNonNull(config, "config must not be null");
    }

    /**
     * Opens the Kafka source.
     *
     * <p>Notable options, and the reasoning:
     * <ul>
     *   <li><b>{@code startingOffsets}</b> only applies when a query has no checkpoint yet. On
     *       restart the checkpoint's offsets win, which is what makes a restart resume rather
     *       than replay the topic. Setting it to {@code earliest} does not, therefore, mean "read
     *       the topic from the start every time"; it means "read from the start the first time".</li>
     *   <li><b>{@code failOnDataLoss} is left at its default of true.</b> It fires when offsets
     *       the checkpoint expects have been deleted by retention, which means the job has
     *       silently skipped events. Turning it off makes the symptom disappear and the missing
     *       revenue stay missing.</li>
     *   <li><b>{@code kafka.group.id} is deliberately not set.</b> Structured Streaming tracks
     *       offsets in its own checkpoint and does not use consumer group management; supplying a
     *       group id makes the job's consumers subject to group rebalances and offset commits it
     *       does not control.</li>
     *   <li><b>{@code maxOffsetsPerTrigger}</b> is the Structured Streaming answer to
     *       backpressure. There is no automatic backpressure here as there was in DStreams: the
     *       engine will happily pull an entire backlog into one enormous micro-batch after an
     *       outage. This caps the batch size so recovery proceeds in bounded steps.</li>
     * </ul>
     *
     * @param spark the session
     * @return the raw Kafka stream, with Kafka's own schema
     */
    public Dataset<Row> readStream(SparkSession spark) {
        Objects.requireNonNull(spark, "spark must not be null");

        DataStreamReader reader = spark.readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", config.kafkaBootstrapServers())
                .option("subscribe", config.kafkaTopic())
                .option("startingOffsets", config.startingOffsets())
                .option("failOnDataLoss", "true")
                .option("includeHeaders", "false");

        if (config.maxOffsetsPerTrigger() > 0) {
            reader = reader.option("maxOffsetsPerTrigger", Long.toString(config.maxOffsetsPerTrigger()));
        }
        return reader.load();
    }

    /**
     * Decodes the Kafka value as UTF-8 JSON and validates it against the contract.
     *
     * <p>The result keeps every input record: valid ones carry a populated
     * {@link EventSchema#EVENT_COLUMN} struct and {@code valid = true}, rejected ones carry the
     * original bytes as a string and a populated {@link EventSchema#INVALID_REASON_COLUMN}.
     * Splitting happens later, so that both sides can be produced from a single pass over one
     * cached micro-batch rather than from two reads of Kafka.
     *
     * @param kafka the raw Kafka stream
     * @return the decoded and validated stream
     */
    public Dataset<Row> decode(Dataset<Row> kafka) {
        Objects.requireNonNull(kafka, "kafka must not be null");

        Dataset<Row> decoded = kafka.select(
                functions.col("key").cast(DataTypes.StringType).as(EventSchema.KAFKA_KEY),
                functions.col("value").cast(DataTypes.StringType).as(EventSchema.RAW_VALUE_COLUMN),
                functions.col("topic").as(EventSchema.KAFKA_TOPIC),
                functions.col("partition").as(EventSchema.KAFKA_PARTITION),
                functions.col("offset").as(EventSchema.KAFKA_OFFSET),
                functions.col("timestamp").as(EventSchema.INGEST_TIME));

        // PERMISSIVE can produce a non-null struct of null fields for invalid JSON.
        // Preserve Spark's parse signal separately from field-level validation.
        var parseSchema = EventSchema.EVENT_SCHEMA.add("_corrupt_record", DataTypes.StringType, true);
        var fields = java.util.Arrays.stream(EventSchema.EVENT_SCHEMA.fieldNames())
                .map(name -> functions.col("_parsed." + name).as(name))
                .toArray(org.apache.spark.sql.Column[]::new);
        return decoded
                .withColumn("_parsed", functions.from_json(functions.col(EventSchema.RAW_VALUE_COLUMN),
                        parseSchema, java.util.Map.of("columnNameOfCorruptRecord", "_corrupt_record")))
                .withColumn(EventSchema.EVENT_COLUMN, functions.when(
                        functions.col("_parsed").isNotNull()
                                .and(functions.col("_parsed._corrupt_record").isNull()),
                        functions.struct(fields)))
                .drop("_parsed")
                // coalesce to false: three-valued SQL logic already collapses these conjunctions
                // to false rather than null, but a downstream `filter(not(valid))` behaves very
                // differently if that ever stops being true, and silently dropping rejected rows
                // is the one outcome this path must not have.
                .withColumn(EventSchema.VALID_COLUMN,
                        functions.coalesce(EventSchema.validEvent(EventSchema.EVENT_COLUMN),
                                functions.lit(false)));
    }

    /**
     * The valid events, flattened into the column layout the sinks and aggregations use.
     *
     * <p>{@link EventSchema#REVENUE} and {@link EventSchema#IS_ORDER} are computed here, once per
     * event, through the UDFs that delegate to {@code common}. Computing them at parse time
     * rather than inside each aggregation means the revenue rule is applied in exactly one place
     * even though three separate queries consume this stream.
     *
     * @param decoded output of {@link #decode(Dataset)}
     * @return the flattened valid events
     */
    public static Dataset<Row> validEvents(Dataset<Row> decoded) {
        Objects.requireNonNull(decoded, "decoded must not be null");

        return decoded
                .filter(functions.col(EventSchema.VALID_COLUMN))
                .select(
                        eventField("orderId").as(EventSchema.ORDER_ID),
                        eventField("userId").as(EventSchema.USER_ID),
                        eventField("productId").as(EventSchema.PRODUCT_ID),
                        eventField("quantity").as(EventSchema.QUANTITY),
                        eventField("amount").as(EventSchema.AMOUNT),
                        eventField("category").as(EventSchema.CATEGORY),
                        eventField("eventType").as(EventSchema.EVENT_TYPE),
                        eventField("timestamp").as(EventSchema.EVENT_TIME),
                        eventField("region").as(EventSchema.REGION),
                        functions.expr(EventSchema.REVENUE_UDF + "(" + EventSchema.EVENT_COLUMN + ")")
                                .as(EventSchema.REVENUE),
                        functions.expr(EventSchema.REVENUE_BEARING_UDF + "("
                                + EventSchema.EVENT_COLUMN + ".eventType)").as(EventSchema.IS_ORDER),
                        functions.col(EventSchema.INGEST_TIME),
                        functions.col(EventSchema.KAFKA_TOPIC),
                        functions.col(EventSchema.KAFKA_PARTITION),
                        functions.col(EventSchema.KAFKA_OFFSET))
                .withColumn(EventSchema.EVENT_DATE, functions.to_date(functions.col(EventSchema.EVENT_TIME)));
    }

    /**
     * The rejected records, shaped for the dead-letter sink.
     *
     * <p>Everything needed to diagnose and to replay is kept: the exact bytes as received, the
     * reason, and the topic/partition/offset coordinates that identify the record in Kafka.
     * A dead-letter store you cannot replay from is a very expensive way of deleting data.
     *
     * @param decoded output of {@link #decode(Dataset)}
     * @return the rejected records
     */
    public static Dataset<Row> invalidRecords(Dataset<Row> decoded) {
        Objects.requireNonNull(decoded, "decoded must not be null");

        return decoded
                .filter(functions.not(functions.col(EventSchema.VALID_COLUMN)))
                .select(
                        functions.col(EventSchema.KAFKA_KEY),
                        functions.col(EventSchema.RAW_VALUE_COLUMN),
                        EventSchema.invalidReason(EventSchema.EVENT_COLUMN)
                                .as(EventSchema.INVALID_REASON_COLUMN),
                        functions.col(EventSchema.KAFKA_TOPIC),
                        functions.col(EventSchema.KAFKA_PARTITION),
                        functions.col(EventSchema.KAFKA_OFFSET),
                        functions.col(EventSchema.INGEST_TIME),
                        functions.current_timestamp().as("rejected_at"))
                .withColumn("ingest_date", functions.to_date(functions.col(EventSchema.INGEST_TIME)));
    }

    private static org.apache.spark.sql.Column eventField(String name) {
        return functions.col(EventSchema.EVENT_COLUMN + "." + name);
    }
}
