package com.analytics.streaming;

import com.analytics.common.EventType;
import com.analytics.common.Metrics;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;

/**
 * Windowed aggregation of the event stream into {@link Metrics}-shaped rows.
 *
 * <h2>One aggregation, three dimensions</h2>
 * The dashboard needs per-category, per-region and platform-wide numbers. The obvious
 * implementation is three {@code groupBy} chains, but in Structured Streaming each aggregation
 * needs its own query, its own read of Kafka and its own state store, so the obvious
 * implementation costs three times the memory and three times the network for data that was
 * already in memory once.
 *
 * <p>Instead each event is exploded into one row per dimension it belongs to, carrying
 * {@code (dimension, dimension_value)}, and a single aggregation groups on
 * {@code (window, dimension, dimension_value)}. One query, one state store, one Kafka read, and
 * the output rows already have exactly the shape {@link Metrics} wants. The cost is a threefold
 * increase in shuffle rows, which is real but far cheaper than three state stores; and unlike
 * {@code cube} or {@code grouping sets}, which Structured Streaming does not support in a
 * streaming aggregation, it actually works.
 *
 * <h2>Event time, not processing time</h2>
 * Windows are built on {@link EventSchema#EVENT_TIME}, the instant the event occurred, never on
 * ingestion or processing time. The contract is explicit about this, and the failure mode is
 * subtle: with processing-time windows, a broker hiccup that delays 30 seconds of traffic does
 * not just delay the numbers, it moves that revenue into the wrong minute, permanently, and the
 * totals still add up so nothing looks wrong.
 *
 * <h2>The funnel</h2>
 * View, cart and order counts are aggregated in the same pass and turned into ratios. These are
 * <b>window ratios, not cohort conversion rates</b>: the users who viewed in a window are not
 * necessarily the users who ordered in it. A true conversion rate needs per-user sessionisation
 * and a stream-stream join with a long watermark, which is a different and much more expensive
 * job. The ratio is the number an operations dashboard actually watches, and calling it what it
 * is beats quietly presenting it as something it is not.
 */
public final class MetricsCalculator implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Struct column holding the exploded (dimension, value) pair. */
    public static final String DIM_COLUMN = "dim";

    public static final String WINDOW_START = "window_start";
    public static final String WINDOW_END = "window_end";
    public static final String DIMENSION = "dimension";
    public static final String DIMENSION_VALUE = "dimension_value";
    public static final String EVENT_COUNT = "event_count";
    public static final String ORDER_COUNT = "order_count";
    public static final String TOTAL_REVENUE = "total_revenue";
    public static final String UNIQUE_USERS = "unique_users";
    public static final String AVG_ORDER_VALUE = "avg_order_value";
    public static final String VIEWED_COUNT = "viewed_count";
    public static final String CART_COUNT = "cart_count";
    public static final String VIEW_TO_CART_RATE = "view_to_cart_rate";
    public static final String CART_TO_ORDER_RATE = "cart_to_order_rate";
    public static final String VIEW_TO_ORDER_RATE = "view_to_order_rate";

    private final JobConfig config;

    /**
     * Creates a calculator.
     *
     * @param config the resolved job configuration; supplies the window length and watermark
     */
    public MetricsCalculator(JobConfig config) {
        this.config = Objects.requireNonNull(config, "config must not be null");
    }

    /**
     * Applies the event-time watermark.
     *
     * <p>Kept separate from {@link #aggregate(Dataset)} for two reasons. It documents that the
     * watermark is a property of the stream rather than of the aggregation, and it lets the
     * aggregation be tested against a bounded batch {@code Dataset}, where a watermark has no
     * meaning, without either weakening the streaming path or duplicating the aggregation logic
     * in the test.
     *
     * @param events the flattened valid events
     * @return the same stream with a watermark on {@link EventSchema#EVENT_TIME}
     */
    public Dataset<Row> withWatermark(Dataset<Row> events) {
        Objects.requireNonNull(events, "events must not be null");
        return events.withWatermark(EventSchema.EVENT_TIME, config.watermarkDelay());
    }

    /**
     * Explodes each event into its dimensions and aggregates into tumbling event-time windows.
     *
     * @param events the flattened valid events, watermarked if this is a stream
     * @return one row per (window, dimension, dimension value)
     */
    public Dataset<Row> aggregate(Dataset<Row> events) {
        Objects.requireNonNull(events, "events must not be null");

        Dataset<Row> exploded = events.withColumn(DIM_COLUMN, functions.explode(functions.array(
                dimension(Metrics.DIMENSION_CATEGORY, functions.col(EventSchema.CATEGORY)),
                dimension(Metrics.DIMENSION_REGION, functions.col(EventSchema.REGION)),
                dimension(Metrics.DIMENSION_GLOBAL, functions.lit(Metrics.DIMENSION_GLOBAL)))));

        Dataset<Row> aggregated = exploded
                .groupBy(
                        functions.window(functions.col(EventSchema.EVENT_TIME), config.windowDuration()),
                        functions.col(DIM_COLUMN + "." + DIMENSION),
                        functions.col(DIM_COLUMN + "." + DIMENSION_VALUE))
                .agg(
                        functions.count(functions.lit(1)).as(EVENT_COUNT),
                        // is_order came from EventType.isRevenueBearing() at parse time, so the
                        // order count and the revenue total can never disagree about which
                        // events are orders.
                        functions.sum(countIf(functions.col(EventSchema.IS_ORDER))).as(ORDER_COUNT),
                        functions.coalesce(functions.sum(functions.col(EventSchema.REVENUE)),
                                functions.lit(BigDecimal.ZERO)).as(TOTAL_REVENUE),
                        // Approximate on purpose. Exact distinct counting keeps every user id
                        // seen in every open window in state; HyperLogLog keeps a fixed-size
                        // sketch for a few percent of error. The contract documents uniqueUsers
                        // as approximate for exactly this reason.
                        functions.approx_count_distinct(functions.col(EventSchema.USER_ID)).as(UNIQUE_USERS),
                        functions.sum(countIf(eventTypeIs(EventType.PRODUCT_VIEWED))).as(VIEWED_COUNT),
                        functions.sum(countIf(eventTypeIs(EventType.CART_ADDED))).as(CART_COUNT));

        return aggregated.select(
                functions.col("window.start").as(WINDOW_START),
                functions.col("window.end").as(WINDOW_END),
                functions.col(DIMENSION),
                functions.col(DIMENSION_VALUE),
                functions.col(EVENT_COUNT),
                functions.col(ORDER_COUNT),
                functions.col(TOTAL_REVENUE).cast(DataTypes.createDecimalType(20, 2)).as(TOTAL_REVENUE),
                functions.col(UNIQUE_USERS),
                // Derived here for the warehouse table only. It is deliberately NOT part of the
                // Metrics JSON: the contract has the reader call Metrics.averageOrderValue() so
                // that a stored average can never drift from the revenue and count it came from.
                ratioDecimal(functions.col(TOTAL_REVENUE), functions.col(ORDER_COUNT)).as(AVG_ORDER_VALUE),
                functions.col(VIEWED_COUNT),
                functions.col(CART_COUNT),
                ratio(functions.col(CART_COUNT), functions.col(VIEWED_COUNT)).as(VIEW_TO_CART_RATE),
                ratio(functions.col(ORDER_COUNT), functions.col(CART_COUNT)).as(CART_TO_ORDER_RATE),
                ratio(functions.col(ORDER_COUNT), functions.col(VIEWED_COUNT)).as(VIEW_TO_ORDER_RATE));
    }

    /**
     * Converts one aggregated row into the shared {@link Metrics} record.
     *
     * @param row         a row produced by {@link #aggregate(Dataset)}
     * @param anomaly     whether the anomaly detector flagged this row
     * @param generatedAt processing-time instant of emission
     * @return the equivalent record
     */
    public static Metrics toMetrics(Row row, boolean anomaly, Instant generatedAt) {
        Objects.requireNonNull(row, "row must not be null");
        Objects.requireNonNull(generatedAt, "generatedAt must not be null");

        BigDecimal revenue = row.getAs(TOTAL_REVENUE);
        return new Metrics(
                EventSchema.toInstant(row.getAs(WINDOW_START)),
                EventSchema.toInstant(row.getAs(WINDOW_END)),
                row.getAs(DIMENSION),
                row.getAs(DIMENSION_VALUE),
                longOf(row, EVENT_COUNT),
                longOf(row, ORDER_COUNT),
                revenue == null ? BigDecimal.ZERO : revenue,
                longOf(row, UNIQUE_USERS),
                anomaly,
                generatedAt);
    }

    /**
     * A copy of an aggregate with the anomaly flag set.
     *
     * <p>{@link Metrics} is a record, so the flag cannot be mutated in place. It is set after the
     * fact because a window is only scored once it is complete, which is generally one window
     * after it was first cached.
     *
     * @param metrics the aggregate
     * @param anomaly the flag value
     * @return the same aggregate with {@code anomaly} set
     */
    public static Metrics withAnomaly(Metrics metrics, boolean anomaly) {
        Objects.requireNonNull(metrics, "metrics must not be null");
        if (metrics.anomaly() == anomaly) {
            return metrics;
        }
        return new Metrics(
                metrics.windowStart(), metrics.windowEnd(), metrics.dimension(), metrics.dimensionValue(),
                metrics.eventCount(), metrics.orderCount(), metrics.totalRevenue(), metrics.uniqueUsers(),
                anomaly, metrics.generatedAt());
    }

    private static long longOf(Row row, String column) {
        Number value = row.getAs(column);
        return value == null ? 0L : value.longValue();
    }

    private static Column dimension(String name, Column value) {
        // The struct field names must match across every element of the array literal, otherwise
        // Spark cannot infer a common element type for it.
        return functions.struct(
                functions.lit(name).as(DIMENSION),
                value.as(DIMENSION_VALUE));
    }

    private static Column eventTypeIs(EventType type) {
        return functions.col(EventSchema.EVENT_TYPE).equalTo(functions.lit(type.toWire()));
    }

    /** 1 when the predicate holds, 0 when it is false or null, so sums never go null. */
    private static Column countIf(Column predicate) {
        return functions.when(predicate, functions.lit(1L)).otherwise(functions.lit(0L));
    }

    /** Ratio as a double, defined as 0 when the denominator is 0 rather than null or NaN. */
    private static Column ratio(Column numerator, Column denominator) {
        return functions.when(denominator.gt(0),
                        numerator.cast(DataTypes.DoubleType).divide(denominator.cast(DataTypes.DoubleType)))
                .otherwise(functions.lit(0.0));
    }

    /** Money ratio at scale 2, defined as 0 when the denominator is 0. */
    private static Column ratioDecimal(Column numerator, Column denominator) {
        return functions.when(denominator.gt(0),
                        numerator.divide(denominator).cast(DataTypes.createDecimalType(20, 2)))
                .otherwise(functions.lit(BigDecimal.ZERO).cast(DataTypes.createDecimalType(20, 2)));
    }
}
