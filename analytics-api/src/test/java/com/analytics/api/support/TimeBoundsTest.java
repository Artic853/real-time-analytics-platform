package com.analytics.api.support;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The regression test for the {@code date_sub} bug.
 *
 * <p>The source guide filtered "last N hours" with {@code date_sub(current_timestamp(), hours)},
 * and Hive's {@code date_sub} subtracts <b>days</b>. The query never errored and the ranking looked
 * plausible; it was simply computed over twenty-four times too much data. These assertions state
 * the correct arithmetic explicitly so that a future "simplification" back to a Hive date function
 * fails here rather than in production.
 */
class TimeBoundsTest {

    private static final Instant NOW = Instant.parse("2026-08-14T10:15:30.500Z");

    @Test
    @DisplayName("24 hours means 24 hours, not 24 days")
    void twentyFourHoursIsADay() {
        TimeBounds bounds = TimeBounds.lastHours(NOW, 24);
        assertEquals(Instant.parse("2026-08-13T10:15:30.500Z"), bounds.lowerBound());
        assertEquals(24L, ChronoUnit.HOURS.between(bounds.lowerBound(), NOW));
        // What the bug produced, stated so the difference is visible rather than implied: the
        // guide's date_sub(current_timestamp(), 24) reached back to 2026-07-21, 24 days.
        assertNotEquals(NOW.minus(24, ChronoUnit.DAYS), bounds.lowerBound());
        assertEquals(Instant.parse("2026-07-21T10:15:30.500Z"), NOW.minus(24, ChronoUnit.DAYS));
    }

    @Test
    @DisplayName("the partition bound is the UTC date of the lower bound, deliberately looser")
    void partitionBoundIsLooser() {
        TimeBounds bounds = TimeBounds.lastHours(NOW, 24);
        // Looser on purpose: rounding this up to the next date would prune away real rows between
        // the start of the day and the exact bound.
        assertEquals("2026-08-13", bounds.partitionLowerDateLiteral());
        assertEquals("2026-08-13 10:15:30.500", bounds.lowerBoundLiteral());
        assertEquals(2L, bounds.partitionDaysSpanned());
    }

    @Test
    @DisplayName("a window that stays inside one UTC day spans one partition date")
    void oneHourStaysInsideADay() {
        TimeBounds bounds = TimeBounds.lastHours(NOW, 1);
        assertEquals(Instant.parse("2026-08-14T09:15:30.500Z"), bounds.lowerBound());
        assertEquals("2026-08-14", bounds.partitionLowerDateLiteral());
        assertEquals(1L, bounds.partitionDaysSpanned());
    }

    @Test
    @DisplayName("a long window counts every day, not the leftover after whole months")
    void longWindowsCountDaysNotPeriods() {
        // Period.getDays() on a 90 day span returns the days left over after whole months, which is
        // how a "days scanned" figure quietly becomes a number in the twenties.
        assertEquals(91L, TimeBounds.lastHours(NOW, 24 * 90).partitionDaysSpanned());
        assertEquals(31L, TimeBounds.lastHours(NOW, 24 * 30).partitionDaysSpanned());
    }

    @Test
    @DisplayName("bounds are computed in UTC regardless of the JVM default zone")
    void isTimeZoneIndependent() {
        // A container in Asia/Kolkata would otherwise shift every bound by 5h30m. The formatters
        // are pinned to UTC, so this holds whatever TZ the test JVM runs in.
        Instant midnightish = Instant.parse("2026-08-14T00:30:00.000Z");
        TimeBounds bounds = TimeBounds.lastHours(midnightish, 1);
        assertEquals("2026-08-13", bounds.partitionLowerDateLiteral());
        assertEquals("2026-08-13 23:30:00.000", bounds.lowerBoundLiteral());
    }

    @ParameterizedTest
    @DisplayName("an out-of-range window is refused rather than clamped silently")
    @ValueSource(ints = {0, -1, -24, 24 * 90 + 1, Integer.MAX_VALUE})
    void rejectsOutOfRange(int hours) {
        assertThrows(IllegalArgumentException.class, () -> TimeBounds.lastHours(NOW, hours));
    }

    @Test
    @DisplayName("the accepted range is inclusive at both ends")
    void acceptsTheBoundaries() {
        assertEquals(1, TimeBounds.lastHours(NOW, TimeBounds.MIN_HOURS).hours());
        assertEquals(TimeBounds.MAX_HOURS, TimeBounds.lastHours(NOW, TimeBounds.MAX_HOURS).hours());
    }
}
