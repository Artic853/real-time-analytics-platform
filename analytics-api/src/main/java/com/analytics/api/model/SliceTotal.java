package com.analytics.api.model;

import com.analytics.common.Metrics;
import com.analytics.common.OrderEvent;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Collection;
import java.util.Objects;

/**
 * One dimension slice summed across every window in the lookback.
 *
 * <h2>What is summable and what is not</h2>
 * {@code eventCount}, {@code orderCount} and {@code totalRevenue} are additive across disjoint
 * windows, so summing them is exact.
 *
 * <p>{@code uniqueUsers} is <b>not</b>. It is a sketch-based approximate distinct count per window,
 * and adding two windows double-counts every user who was active in both. This record therefore
 * reports {@link #maxUniqueUsersInAWindow()} — the largest single-window figure, which is a genuine
 * lower bound on distinct users over the period — and names it accordingly. Summing it and calling
 * the result "unique users" is a common and completely silent error; the number looks plausible and
 * is wrong by however much the audience overlaps.
 *
 * @param dimension               the dimension
 * @param dimensionValue          the slice
 * @param windows                 how many windows were summed
 * @param eventCount              summed events
 * @param orderCount              summed revenue-bearing orders
 * @param totalRevenue            summed revenue, scale 2
 * @param averageOrderValue       revenue / orders over the whole period, scale 2
 * @param maxUniqueUsersInAWindow largest single-window approximate distinct user count
 * @param anomalousWindows        how many of the summed windows carry the anomaly flag
 */
public record SliceTotal(
        String dimension,
        String dimensionValue,
        int windows,
        long eventCount,
        long orderCount,
        BigDecimal totalRevenue,
        BigDecimal averageOrderValue,
        long maxUniqueUsersInAWindow,
        int anomalousWindows) {

    /**
     * Sums a collection of aggregates that all belong to the same slice.
     *
     * @param dimension      the dimension the slice belongs to
     * @param dimensionValue the slice value
     * @param windows        the aggregates; may be empty
     * @return the summed slice
     */
    public static SliceTotal sum(String dimension, String dimensionValue, Collection<Metrics> windows) {
        Objects.requireNonNull(dimension, "dimension must not be null");
        Objects.requireNonNull(dimensionValue, "dimensionValue must not be null");
        Objects.requireNonNull(windows, "windows must not be null");

        long events = 0L;
        long orders = 0L;
        long maxUnique = 0L;
        int anomalies = 0;
        BigDecimal revenue = BigDecimal.ZERO.setScale(OrderEvent.MONEY_SCALE, RoundingMode.UNNECESSARY);

        for (Metrics m : windows) {
            events += m.eventCount();
            orders += m.orderCount();
            revenue = revenue.add(m.totalRevenue());
            maxUnique = Math.max(maxUnique, m.uniqueUsers());
            if (m.anomaly()) {
                anomalies++;
            }
        }

        BigDecimal aov = orders == 0L
                ? BigDecimal.ZERO.setScale(OrderEvent.MONEY_SCALE, RoundingMode.UNNECESSARY)
                : revenue.divide(BigDecimal.valueOf(orders), OrderEvent.MONEY_SCALE, RoundingMode.HALF_UP);

        return new SliceTotal(dimension, dimensionValue, windows.size(), events, orders,
                revenue.setScale(OrderEvent.MONEY_SCALE, RoundingMode.HALF_UP), aov, maxUnique, anomalies);
    }
}
