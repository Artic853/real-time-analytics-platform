package com.analytics.streaming;

import com.analytics.common.EventType;
import com.analytics.common.OrderEvent;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import java.math.BigDecimal;
import java.time.Instant;
import java.sql.Timestamp;

/**
 * The Spark-side binding of the wire contract in {@code docs/EVENT_SCHEMA.md}.
 *
 * <p>Everything that depends on the shape of an {@code OrderEvent} lives here, so that when the
 * contract changes there is exactly one file to change and one file to review.
 *
 * <h2>Two things the schema gets right on purpose</h2>
 * <ul>
 *   <li>{@code amount} is {@code DecimalType(12, 2)}, never {@code DoubleType}. Binary floating
 *       point cannot represent most decimal currency values exactly; summing millions of doubles
 *       accumulates error, and a revenue total that does not reconcile against the source data is
 *       worse than no revenue total at all.</li>
 *   <li>{@code timestamp} is {@code TimestampType}, parsed from the fixed-width
 *       {@code yyyy-MM-dd'T'HH:mm:ss.SSS'Z'} form. Spark's JSON reader parses that shape directly
 *       into a timestamp, which is why the producer was made to emit a fixed number of fractional
 *       digits in the first place.</li>
 * </ul>
 *
 * <h2>Nullability, and why the checks below still work</h2>
 * The field nullability flags mirror the contract's snippet exactly ({@code false}: all nine
 * fields are required). That does <b>not</b> mean Spark refuses to produce a null there.
 * {@code from_json} is itself a nullable expression: a payload that is not valid JSON yields a
 * null struct, and a payload that is valid JSON but missing a field yields a null for that field
 * regardless of the flag. Because the outer struct is nullable, {@code isNotNull} checks on its
 * children are never optimised away, so {@link #validEvent(String)} is a real runtime filter and
 * not a no-op the planner deletes.
 */
public final class EventSchema {

    /** Name of the struct column that {@code from_json} writes into. */
    public static final String EVENT_COLUMN = "event";

    /** Name of the raw, undecoded Kafka value, retained for the dead-letter path. */
    public static final String RAW_VALUE_COLUMN = "raw_value";

    /** Name of the boolean column marking a record as parseable and contract-conformant. */
    public static final String VALID_COLUMN = "valid";

    /** Name of the column explaining why a record was rejected. */
    public static final String INVALID_REASON_COLUMN = "invalid_reason";

    /*
     * Flattened output column names.
     *
     * snake_case, and `timestamp` is renamed to `event_time`. Both choices are for the Hive sink:
     * `timestamp` is a reserved word in HiveQL and a column of that name has to be back-quoted in
     * every query anyone ever writes against the table. `event_time` also reads unambiguously
     * next to `ingest_time`, which matters because confusing the two is the single most common
     * cause of a windowing bug.
     */
    public static final String ORDER_ID = "order_id";
    public static final String USER_ID = "user_id";
    public static final String PRODUCT_ID = "product_id";
    public static final String QUANTITY = "quantity";
    public static final String AMOUNT = "amount";
    public static final String CATEGORY = "category";
    public static final String EVENT_TYPE = "event_type";
    public static final String EVENT_TIME = "event_time";
    public static final String REGION = "region";

    /** Revenue contribution of the event, computed through {@code common}. */
    public static final String REVENUE = "revenue";

    /** Whether the event is revenue bearing, computed through {@code common}. */
    public static final String IS_ORDER = "is_order";

    /** Kafka's own record timestamp: when the broker received it, i.e. ingestion time. */
    public static final String INGEST_TIME = "ingest_time";

    public static final String KAFKA_KEY = "kafka_key";
    public static final String KAFKA_TOPIC = "kafka_topic";
    public static final String KAFKA_PARTITION = "kafka_partition";
    public static final String KAFKA_OFFSET = "kafka_offset";

    /** Event-time date, {@code yyyy-MM-dd}. The coarse partition key of the raw table. */
    public static final String EVENT_DATE = "event_date";

    /** SQL name of the UDF that delegates to {@link OrderEvent#revenueContribution()}. */
    public static final String REVENUE_UDF = "revenue_contribution";

    /** SQL name of the UDF that delegates to {@link EventType#isRevenueBearing()}. */
    public static final String REVENUE_BEARING_UDF = "is_revenue_bearing";

    /**
     * The event schema, field for field and type for type as specified in
     * {@code docs/EVENT_SCHEMA.md}.
     *
     * <p>Written out in the same order and with the same nullability flags as the contract's own
     * snippet so the two can be diffed by eye, and by
     * {@code EventSchemaTest.matchesTheDocumentedContract}.
     */
    public static final StructType EVENT_SCHEMA = new StructType()
            .add("orderId", DataTypes.StringType, false)
            .add("userId", DataTypes.StringType, false)
            .add("productId", DataTypes.StringType, false)
            .add("quantity", DataTypes.IntegerType, false)
            .add("amount", DataTypes.createDecimalType(12, 2), false)
            .add("category", DataTypes.StringType, false)
            .add("eventType", DataTypes.StringType, false)
            .add("timestamp", DataTypes.TimestampType, false)
            .add("region", DataTypes.StringType, false);

    /** The nine contract field names, in contract order. */
    public static final String[] CONTRACT_FIELDS = {
            "orderId", "userId", "productId", "quantity", "amount", "category", "eventType",
            "timestamp", "region"
    };

    private EventSchema() {
    }

    /**
     * The wire names of every known event type, taken from {@code common} rather than retyped.
     *
     * @return the accepted {@code eventType} values
     */
    public static String[] knownEventTypes() {
        EventType[] types = EventType.values();
        String[] names = new String[types.length];
        for (int i = 0; i < types.length; i++) {
            names[i] = types[i].toWire();
        }
        return names;
    }

    /**
     * The condition a decoded record must satisfy to be treated as a valid event.
     *
     * <p>Mirrors, deliberately and one-for-one, the invariants that {@link OrderEvent}'s compact
     * constructor enforces. That matters because {@link #REVENUE_UDF} constructs an
     * {@code OrderEvent} for every surviving row: if this filter were weaker than the record's own
     * validation, the UDF would throw mid-batch and take the query down, which is exactly the
     * failure mode the dead-letter path exists to prevent.
     *
     * <p>{@code category} and {@code region} are checked for presence but <b>not</b> for
     * membership of the enumerated lists. The contract makes adding an {@code EventType} a
     * breaking change and says nothing of the sort about categories, so a new category is an
     * expected event, and dead-lettering a legitimate new product line would be a self-inflicted
     * outage. An unknown {@code eventType}, by contrast, is rejected exactly as the contract
     * requires.
     *
     * @param eventColumn name of the struct column produced by {@code from_json}
     * @return the validity condition
     */
    public static Column validEvent(String eventColumn) {
        Column event = functions.col(eventColumn);
        return event.isNotNull()
                .and(field(eventColumn, "orderId").isNotNull())
                .and(functions.length(functions.trim(field(eventColumn, "orderId"))).gt(0))
                .and(field(eventColumn, "userId").isNotNull())
                .and(field(eventColumn, "productId").isNotNull())
                .and(field(eventColumn, "quantity").isNotNull())
                .and(field(eventColumn, "quantity").gt(0))
                .and(field(eventColumn, "amount").isNotNull())
                .and(field(eventColumn, "amount").geq(functions.lit(BigDecimal.ZERO)))
                .and(field(eventColumn, "category").isNotNull())
                .and(field(eventColumn, "eventType").isNotNull())
                .and(field(eventColumn, "eventType").isin((Object[]) knownEventTypes()))
                .and(field(eventColumn, "timestamp").isNotNull())
                .and(field(eventColumn, "region").isNotNull());
    }

    /**
     * A human readable reason for rejecting a record, evaluated in the same order as
     * {@link #validEvent(String)} so the first failing check is the one reported.
     *
     * <p>A dead-letter record without a reason is nearly useless: somebody has to re-derive, by
     * hand, why a payload that looks fine was rejected. Computing it here costs one extra
     * projection on the rejected rows only.
     *
     * @param eventColumn name of the struct column produced by {@code from_json}
     * @return a string column carrying the rejection reason
     */
    public static Column invalidReason(String eventColumn) {
        return functions
                .when(functions.col(eventColumn).isNull(), functions.lit("unparseable JSON or schema mismatch"))
                .when(field(eventColumn, "orderId").isNull(), functions.lit("missing orderId"))
                .when(functions.length(functions.trim(field(eventColumn, "orderId"))).leq(0),
                        functions.lit("blank orderId"))
                .when(field(eventColumn, "userId").isNull(), functions.lit("missing userId"))
                .when(field(eventColumn, "productId").isNull(), functions.lit("missing productId"))
                .when(field(eventColumn, "quantity").isNull(), functions.lit("missing quantity"))
                .when(field(eventColumn, "quantity").leq(0), functions.lit("non-positive quantity"))
                .when(field(eventColumn, "amount").isNull(), functions.lit("missing amount"))
                .when(field(eventColumn, "amount").lt(functions.lit(BigDecimal.ZERO)),
                        functions.lit("negative amount"))
                .when(field(eventColumn, "category").isNull(), functions.lit("missing category"))
                .when(field(eventColumn, "eventType").isNull(), functions.lit("missing eventType"))
                .when(functions.not(field(eventColumn, "eventType").isin((Object[]) knownEventTypes())),
                        functions.concat(functions.lit("unknown eventType: "),
                                field(eventColumn, "eventType")))
                .when(field(eventColumn, "timestamp").isNull(),
                        functions.lit("missing or unparseable timestamp"))
                .when(field(eventColumn, "region").isNull(), functions.lit("missing region"))
                .otherwise(functions.lit("unknown"));
    }

    /**
     * Registers the UDFs that keep the revenue rule in {@code common} rather than in SQL.
     *
     * <p>It would be faster to write {@code when(event_type = 'ORDER_CREATED', amount)} inline.
     * It would also be a second, independent copy of the single rule this whole system is most
     * likely to get wrong: {@code PAYMENT_COMPLETED} carries the same amount as the
     * {@code ORDER_CREATED} that preceded it, so summing both silently doubles every sale, and a
     * doubled revenue figure looks entirely plausible on a dashboard. Routing every row through
     * {@link OrderEvent#revenueContribution()} means the streaming job, any batch reconciliation
     * job, and the unit tests in {@code common} cannot disagree about what revenue is.
     *
     * <p>The cost is real: one {@code OrderEvent} allocation and one {@code BigDecimal} rescale
     * per row, plus the row-to-object conversion Spark cannot see through or code-generate. That
     * is the price of having one definition instead of two, and it is paid on the parse path
     * only, once per event.
     *
     * @param spark the session to register into
     */
    public static void registerUdfs(SparkSession spark) {
        spark.udf().register(REVENUE_UDF,
                (UDF1<Row, BigDecimal>) row -> row == null ? null : toOrderEvent(row).revenueContribution(),
                DataTypes.createDecimalType(12, 2));

        spark.udf().register(REVENUE_BEARING_UDF,
                (UDF1<String, Boolean>) wire ->
                        wire == null ? Boolean.FALSE : EventType.fromWire(wire).isRevenueBearing(),
                DataTypes.BooleanType);
    }

    /**
     * Converts a decoded event struct into the shared {@link OrderEvent} record.
     *
     * <p>Rows reaching this method have already passed {@link #validEvent(String)}, so the
     * record's own validation should never fire. If it does, that is a genuine drift between this
     * class's filter and {@code common}'s invariants, and failing loudly is the correct response:
     * silently coercing the row would put a value into the revenue total that the contract says
     * cannot exist.
     *
     * @param row a row shaped like {@link #EVENT_SCHEMA}
     * @return the equivalent record
     */
    public static OrderEvent toOrderEvent(Row row) {
        Instant eventTime = toInstant(row.getAs("timestamp"));
        return new OrderEvent(
                row.getAs("orderId"),
                row.getAs("userId"),
                row.getAs("productId"),
                row.<Number>getAs("quantity").intValue(),
                row.getAs("amount"),
                row.getAs("category"),
                EventType.fromWire(row.getAs("eventType")),
                eventTime,
                row.getAs("region"));
    }

    /**
     * Converts whatever Spark hands back for a {@code TimestampType} column into an {@link Instant}.
     *
     * <p>Which of the two it is depends on {@code spark.sql.datetime.java8API.enabled}: with the
     * default it is a {@link Timestamp}, with the Java 8 API enabled it is already an
     * {@link Instant}. This job does not turn that flag on, but a session it is embedded in
     * might, and the failure mode is a ClassCastException thrown from inside a UDF halfway
     * through a batch. Handling both costs one instanceof.
     *
     * @param value the value Spark produced for a timestamp column
     * @return the equivalent instant
     */
    public static Instant toInstant(Object value) {
        if (value instanceof Instant instant) {
            return instant;
        }
        if (value instanceof Timestamp timestamp) {
            return timestamp.toInstant();
        }
        throw new IllegalArgumentException("Not a timestamp value: "
                + (value == null ? "null" : value.getClass().getName()));
    }

    private static Column field(String eventColumn, String fieldName) {
        return functions.col(eventColumn + "." + fieldName);
    }
}
