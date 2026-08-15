package com.analytics.api.support;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.Objects;

/**
 * Time bounds for the batch (Hive) query path.
 *
 * <h2>The {@code date_sub} bug this class exists to prevent</h2>
 * The guide this project is modelled on built its "last N hours" filter as:
 *
 * <pre>{@code
 * WHERE event_time >= date_sub(current_timestamp(), 24)   -- <-- wrong
 * }</pre>
 *
 * <p>Hive's {@code date_sub(start, days)} subtracts <b>days</b>, not hours. So "last 24 hours"
 * silently meant "last 24 <i>days</i>" — a query that returns a plausible-looking, wrong answer,
 * roughly 24x too much data, with no error anywhere. Worse, it also truncates its argument to a
 * date, so the "hourly" window had day granularity to begin with.
 *
 * <p>The fix is not a different Hive function. It is to compute the bound in Java, where the unit
 * is in the type system ({@link Duration#ofHours(long)}), and pass it as a bound
 * {@code PreparedStatement} parameter. SQL then contains no arithmetic to get wrong, and no string
 * formatting for an injection to hide in.
 *
 * <h2>Two bounds, not one</h2>
 * The raw event table is partitioned by {@code (event_date, region)} (see {@code docs/STREAMING.md}).
 * A predicate on {@code event_time} alone is correct but reads every partition ever written,
 * because Hive cannot infer a partition bound from a non-partition column. So every query carries
 * both:
 *
 * <ul>
 *   <li>{@link #partitionLowerDate()} on {@code event_date} — prunes partitions. It is the UTC date
 *       of the lower bound, so it is deliberately <i>looser</i> than the exact bound. Rounding it
 *       up would prune away real rows.</li>
 *   <li>{@link #lowerBound()} on {@code event_time} — the exact instant, which removes the extra
 *       rows the looser partition filter let through.</li>
 * </ul>
 *
 * Loose-then-exact is the only safe order. Exact-only is slow; loose-only over-reports.
 *
 * @param now        the reference instant the window is measured back from
 * @param hours      the size of the window in hours
 * @param lowerBound the exact inclusive lower bound on event time
 */
public record TimeBounds(Instant now, int hours, Instant lowerBound) {

    /** Smallest window this API will accept. */
    public static final int MIN_HOURS = 1;

    /**
     * Largest window this API will accept.
     *
     * <p>A cap exists because the endpoint is unauthenticated and a Hive scan is expensive; 90 days
     * is generous for a dashboard and still bounded.
     */
    public static final int MAX_HOURS = 24 * 90;

    /**
     * Hive renders a {@code DATE} literal as {@code yyyy-MM-dd}. The partition column is bound as a
     * string in that form rather than as a {@code java.sql.Date}, because Hive's JDBC driver
     * converts {@code java.sql.Date} through the JVM default time zone and the warehouse is written
     * with {@code spark.sql.session.timeZone=UTC}.
     */
    public static final DateTimeFormatter HIVE_DATE = DateTimeFormatter.ofPattern("yyyy-MM-dd")
            .withZone(ZoneOffset.UTC);

    /**
     * Hive renders a {@code TIMESTAMP} literal as {@code yyyy-MM-dd HH:mm:ss[.f...]}, with a space
     * and no zone. Bound as a string for the same time zone reason as the date above: Hive's
     * {@code TIMESTAMP} carries no zone, and the warehouse's clock is UTC.
     */
    public static final DateTimeFormatter HIVE_TIMESTAMP =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC);

    /** Validates the bounds. */
    public TimeBounds {
        Objects.requireNonNull(now, "now must not be null");
        Objects.requireNonNull(lowerBound, "lowerBound must not be null");
        if (hours < MIN_HOURS || hours > MAX_HOURS) {
            throw new IllegalArgumentException(
                    "hours must be between " + MIN_HOURS + " and " + MAX_HOURS + ", got " + hours);
        }
    }

    /**
     * Builds the bounds for a window of {@code hours} ending now.
     *
     * @param now   the reference instant
     * @param hours the window size in hours
     * @return the bounds
     * @throws IllegalArgumentException if {@code hours} is outside [{@value #MIN_HOURS},
     *                                  {@value #MAX_HOURS}]
     */
    public static TimeBounds lastHours(Instant now, int hours) {
        Objects.requireNonNull(now, "now must not be null");
        if (hours < MIN_HOURS || hours > MAX_HOURS) {
            throw new IllegalArgumentException(
                    "hours must be between " + MIN_HOURS + " and " + MAX_HOURS + ", got " + hours);
        }
        // Duration.ofHours, so the unit cannot be misread. This is the whole point of the class.
        return new TimeBounds(now, hours, now.minus(Duration.ofHours(hours)));
    }

    /**
     * The UTC date of the lower bound, for the partition predicate.
     *
     * @return the date to compare {@code event_date} against with {@code >=}
     */
    public LocalDate partitionLowerDate() {
        return LocalDate.ofInstant(lowerBound, ZoneOffset.UTC);
    }

    /**
     * The partition predicate value, as Hive formats a {@code DATE}.
     *
     * @return {@code yyyy-MM-dd} in UTC
     */
    public String partitionLowerDateLiteral() {
        return HIVE_DATE.format(lowerBound);
    }

    /**
     * The exact predicate value, as Hive formats a {@code TIMESTAMP}.
     *
     * @return {@code yyyy-MM-dd HH:mm:ss.SSS} in UTC
     */
    public String lowerBoundLiteral() {
        return HIVE_TIMESTAMP.format(lowerBound);
    }

    /**
     * How many whole days the window spans, for logging and for the cache key.
     *
     * @return the number of distinct UTC dates the window can touch
     */
    public long partitionDaysSpanned() {
        // ChronoUnit.DAYS, not Period.getDays(): Period splits a span into years/months/days, so
        // getDays() on a 90 day span returns the leftover days after whole months, not 90.
        return ChronoUnit.DAYS.between(partitionLowerDate(), LocalDate.ofInstant(now, ZoneOffset.UTC)) + 1L;
    }
}
