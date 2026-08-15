package com.analytics.streaming;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProgressSnapshotTest {

    private static final Instant BATCH_AT = Instant.parse("2026-08-14T10:16:02.418Z");

    private static ProgressSnapshot snapshot(double inRate, double outRate,
                                             Instant maxEventTime, Instant watermark) {
        return new ProgressSnapshot("hot-metrics", 42L, 5000L, inRate, outRate, 1234L,
                BATCH_AT, maxEventTime, watermark);
    }

    @Test
    @DisplayName("end to end lag is measured against the newest event time")
    void endToEndLag() {
        ProgressSnapshot s = snapshot(500, 600, Instant.parse("2026-08-14T10:16:00.418Z"), null);
        assertEquals(2000L, s.endToEndLagMillis().orElseThrow());
    }

    @Test
    @DisplayName("watermark lag is reported separately and is larger by the allowed lateness")
    void watermarkLag() {
        ProgressSnapshot s = snapshot(500, 600,
                Instant.parse("2026-08-14T10:16:00.418Z"),
                Instant.parse("2026-08-14T10:11:00.418Z"));

        // Five minutes of allowed lateness shows up as five minutes of extra watermark lag. If
        // the two were reported as one number, somebody would conclude the pipeline was five
        // minutes behind when in fact it was two seconds behind and correctly configured.
        assertEquals(2_000L, s.endToEndLagMillis().orElseThrow());
        assertEquals(302_000L, s.watermarkLagMillis().orElseThrow());
    }

    @Test
    @DisplayName("a query with no event time reports no lag rather than a fake zero")
    void noEventTime() {
        ProgressSnapshot s = snapshot(500, 600, null, null);
        assertTrue(s.endToEndLagMillis().isEmpty());
        assertTrue(s.watermarkLagMillis().isEmpty());
        assertTrue(s.toJson().contains("\"endToEndLagMillis\":null"));
        assertTrue(s.toJson().contains("\"maxEventTime\":null"));
    }

    @Test
    @DisplayName("clock skew from the future is clamped to zero rather than charted as negative lag")
    void futureEventTimeIsClamped() {
        ProgressSnapshot s = snapshot(500, 600, BATCH_AT.plusSeconds(30), null);
        assertEquals(0L, s.endToEndLagMillis().orElseThrow());
    }

    @Test
    @DisplayName("keeping up compares processing rate against arrival rate")
    void keepingUp() {
        assertTrue(snapshot(500, 600, null, null).keepingUp());
        assertTrue(snapshot(500, 500, null, null).keepingUp());
        assertFalse(snapshot(900, 400, null, null).keepingUp());
    }

    @Test
    @DisplayName("an idle batch is healthy, not falling behind")
    void idleBatch() {
        // Spark reports NaN rates when there was nothing to process. A naive comparison would
        // flag every quiet minute as an unhealthy stream.
        ProgressSnapshot idle = new ProgressSnapshot("raw-events", 7L, 0L,
                Double.NaN, Double.NaN, 12L, BATCH_AT, null, null);
        assertTrue(idle.keepingUp());
        assertTrue(idle.toJson().contains("\"inputRowsPerSecond\":0.0"),
                "NaN is not valid JSON and would make the whole document unparseable");
    }

    @Test
    @DisplayName("the JSON carries the measured numbers a dashboard needs")
    void json() {
        ProgressSnapshot s = snapshot(1500.5, 1600.25,
                Instant.parse("2026-08-14T10:16:00.418Z"),
                Instant.parse("2026-08-14T10:11:00.418Z"));
        String json = s.toJson();

        assertTrue(json.startsWith("{") && json.endsWith("}"));
        assertTrue(json.contains("\"queryName\":\"hot-metrics\""));
        assertTrue(json.contains("\"batchId\":42"));
        assertTrue(json.contains("\"numInputRows\":5000"));
        assertTrue(json.contains("\"inputRowsPerSecond\":1500.5"));
        assertTrue(json.contains("\"processedRowsPerSecond\":1600.25"));
        assertTrue(json.contains("\"triggerExecutionMillis\":1234"));
        assertTrue(json.contains("\"batchTimestamp\":\"2026-08-14T10:16:02.418Z\""));
        assertTrue(json.contains("\"endToEndLagMillis\":2000"));
        assertTrue(json.contains("\"watermarkLagMillis\":302000"));
        assertTrue(json.contains("\"keepingUp\":true"));
    }

    @Test
    @DisplayName("the log line names the query and both lags")
    void describe() {
        String line = snapshot(10, 20, Instant.parse("2026-08-14T10:16:00.418Z"), null).describe();
        assertTrue(line.contains("hot-metrics"));
        assertTrue(line.contains("lag=2000ms"));
        assertTrue(line.contains("watermarkLag=n/a"));
    }
}
