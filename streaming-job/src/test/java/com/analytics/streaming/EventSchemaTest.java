package com.analytics.streaming;

import com.analytics.common.EventType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Guards the Spark binding against the wire contract in {@code docs/EVENT_SCHEMA.md}.
 *
 * <p>Needs no SparkSession: a {@code StructType} is a plain object, so this runs in milliseconds
 * and is the first thing to fail if somebody edits the schema without editing the contract.
 */
class EventSchemaTest {

    @Test
    @DisplayName("the schema has exactly the nine contract fields, in contract order")
    void matchesTheDocumentedContract() {
        String[] actual = Arrays.stream(EventSchema.EVENT_SCHEMA.fields())
                .map(StructField::name)
                .toArray(String[]::new);

        assertArrayEquals(EventSchema.CONTRACT_FIELDS, actual);
        assertEquals(9, EventSchema.EVENT_SCHEMA.fields().length);
    }

    @Test
    @DisplayName("amount is DecimalType(12,2) and emphatically not a double")
    void amountIsDecimal() {
        assertEquals(DataTypes.createDecimalType(12, 2), EventSchema.EVENT_SCHEMA.apply("amount").dataType());
        // Stated as its own assertion because binding money to a double is the single defect the
        // contract calls out by name, and it is invisible until revenue stops reconciling.
        assertNotEquals(DataTypes.DoubleType, EventSchema.EVENT_SCHEMA.apply("amount").dataType());
    }

    @Test
    @DisplayName("field types match the contract")
    void fieldTypes() {
        assertEquals(DataTypes.StringType, EventSchema.EVENT_SCHEMA.apply("orderId").dataType());
        assertEquals(DataTypes.StringType, EventSchema.EVENT_SCHEMA.apply("userId").dataType());
        assertEquals(DataTypes.StringType, EventSchema.EVENT_SCHEMA.apply("productId").dataType());
        assertEquals(DataTypes.IntegerType, EventSchema.EVENT_SCHEMA.apply("quantity").dataType());
        assertEquals(DataTypes.StringType, EventSchema.EVENT_SCHEMA.apply("category").dataType());
        assertEquals(DataTypes.StringType, EventSchema.EVENT_SCHEMA.apply("eventType").dataType());
        assertEquals(DataTypes.TimestampType, EventSchema.EVENT_SCHEMA.apply("timestamp").dataType());
        assertEquals(DataTypes.StringType, EventSchema.EVENT_SCHEMA.apply("region").dataType());
    }

    @Test
    @DisplayName("every field is declared required, as the contract says")
    void everyFieldIsRequired() {
        for (StructField field : EventSchema.EVENT_SCHEMA.fields()) {
            assertFalse(field.nullable(), field.name() + " is required by the contract");
        }
    }

    @Test
    @DisplayName("accepted event types come from common's enum rather than a retyped list")
    void knownEventTypesComeFromCommon() {
        String[] expected = Arrays.stream(EventType.values()).map(EventType::toWire).toArray(String[]::new);
        assertArrayEquals(expected, EventSchema.knownEventTypes());
        assertEquals(6, EventSchema.knownEventTypes().length);
    }

    @Test
    @DisplayName("timestamps are read whichever representation Spark hands back")
    void timestampConversion() {
        Instant instant = Instant.parse("2026-08-14T10:15:30.123Z");
        assertEquals(instant, EventSchema.toInstant(Timestamp.from(instant)));
        assertEquals(instant, EventSchema.toInstant(instant));
        assertThrows(IllegalArgumentException.class, () -> EventSchema.toInstant("2026-08-14"));
        assertThrows(IllegalArgumentException.class, () -> EventSchema.toInstant(null));
    }

    @Test
    @DisplayName("the flattened column names avoid Hive reserved words")
    void flattenedNames() {
        // `timestamp` is reserved in HiveQL; a column with that name needs back-quoting in every
        // query written against the table for the rest of its life.
        assertEquals("event_time", EventSchema.EVENT_TIME);
        assertNotEquals("timestamp", EventSchema.EVENT_TIME);
        assertEquals("ingest_time", EventSchema.INGEST_TIME);
    }
}
