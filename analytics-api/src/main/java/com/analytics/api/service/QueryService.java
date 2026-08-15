package com.analytics.api.service;

import com.analytics.api.config.AnalyticsProperties;
import com.analytics.api.model.DataStatus;
import com.analytics.api.model.Responses;
import com.analytics.api.support.Json;
import com.analytics.api.support.TimeBounds;
import com.analytics.common.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * The batch query path: Hive JDBC, pooled, parameterised, cached and time bounded.
 *
 * <h2>The time-bound bug this class was written around</h2>
 * The guide this project came from filtered "last N hours" with
 * {@code date_sub(current_timestamp(), hours)}. Hive's {@code date_sub(start, num_days)} subtracts
 * <b>days</b>. "Last 24 hours" therefore meant last 24 <i>days</i> — a query that never errored,
 * returned a plausible ranking, and was wrong by a factor of twenty-four. {@link TimeBounds}
 * computes the bound in Java where the unit is in the type, and it is passed as a parameter. See
 * that class for the full reasoning, including why the query carries a partition bound as well as
 * an exact one.
 *
 * <h2>Parameterised, always</h2>
 * Every value in every predicate is a {@code ?} bound through {@link PreparedStatement}. Nothing is
 * interpolated into SQL with string concatenation — not the timestamps, not the limit. The only
 * part of a statement built from a variable is the table name, which comes from configuration
 * rather than from a request and is validated against a strict identifier pattern before use,
 * because JDBC cannot parameterise an identifier.
 *
 * <h2>Failure is a response, not an exception</h2>
 * Hive being unreachable is an expected operating state for this service, not an error: the
 * realtime half of the dashboard runs from Redis and is unaffected. So a JDBC failure becomes a
 * {@link BackendUnavailableException} which the exception handler renders as an
 * {@link DataStatus#UNAVAILABLE} body — an honest empty answer, not a 500 and not a zero.
 */
@Service
public class QueryService {

    private static final Logger log = LoggerFactory.getLogger(QueryService.class);

    /**
     * A table name this service is willing to interpolate.
     *
     * <p>JDBC cannot bind an identifier, so the table name is the one part of the SQL that is
     * built by concatenation. It comes from configuration, never from a request, and it still has
     * to match this pattern: an operator typo becomes a startup-visible error instead of a
     * surprising query.
     */
    private static final java.util.regex.Pattern SAFE_TABLE =
            java.util.regex.Pattern.compile("[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)?");

    private final ObjectProvider<DataSource> dataSource;
    private final AnalyticsProperties properties;
    private final CacheService cache;

    /**
     * Creates the service.
     *
     * @param dataSource lazily resolved, because the pool bean is absent when
     *                   {@code analytics.hive.enabled} is false and this service must still exist
     *                   to report {@link DataStatus#DISABLED}
     * @param properties Hive settings
     * @param cache      the batch result cache
     */
    public QueryService(ObjectProvider<DataSource> dataSource,
                        AnalyticsProperties properties,
                        CacheService cache) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.cache = Objects.requireNonNull(cache, "cache must not be null");
    }

    /**
     * Top products by revenue over the last {@code hours} hours.
     *
     * @param hours the window in hours; validated against {@link TimeBounds}'s bounds
     * @param limit how many products to return, capped by {@code analytics.hive.max-rows}
     * @return the ranking, or an honest unavailable/disabled response
     * @throws IllegalArgumentException    if {@code hours} is out of range
     * @throws BackendUnavailableException if Hive cannot be reached
     */
    public Responses.TopProducts topProducts(int hours, int limit) {
        Instant now = Instant.now();
        TimeBounds bounds = TimeBounds.lastHours(now, hours);
        int rows = Math.max(1, Math.min(properties.getHive().getMaxRows(), limit));
        String table = requireSafeTable(properties.getHive().getRawEventsTable());

        if (!properties.getHive().isEnabled()) {
            return new Responses.TopProducts(DataStatus.DISABLED,
                    "The batch query path is switched off (analytics.hive.enabled=false). "
                            + "The realtime endpoints are unaffected.",
                    Json.format(now), hours, bounds.lowerBoundLiteral(),
                    bounds.partitionLowerDateLiteral(), table, false, null, List.of());
        }

        String key = "top-products|" + table + '|' + hours + '|' + rows + '|'
                // The bucket makes the cache key change once per TTL rather than on every request,
                // so successive callers inside one TTL share an answer instead of each computing a
                // slightly different lower bound and missing the cache every time.
                + (now.getEpochSecond() / Math.max(1, cache.ttl().toSeconds()));
        boolean alreadyCached = cache.isCached(key);

        Responses.TopProducts result = cache.batch(key, Responses.TopProducts.class,
                () -> runTopProducts(bounds, rows, table, now));

        return alreadyCached
                ? new Responses.TopProducts(result.status(), result.message(), Json.format(now),
                        result.hours(), result.lowerBound(), result.partitionLowerDate(),
                        result.table(), true, result.elapsedMillis(), result.products())
                : result;
    }

    private Responses.TopProducts runTopProducts(TimeBounds bounds, int rows, String table, Instant now) {
        // Both predicates are deliberate:
        //   event_date  >= ?  prunes partitions. The table is partitioned by (event_date, region),
        //                     and Hive cannot infer a partition bound from event_time, so without
        //                     this the query reads every partition ever written.
        //   event_time  >= ?  is the exact bound. The partition bound is the UTC *date* of the
        //                     lower bound and is therefore looser; this removes the extra rows.
        //   is_order          is the streaming job's materialisation of the contract's revenue
        //                     rule: only ORDER_CREATED is revenue bearing. Summing every event's
        //                     amount would double every sale via PAYMENT_COMPLETED.
        String sql = "SELECT product_id,"
                + " SUM(revenue) AS revenue,"
                + " SUM(quantity) AS units,"
                + " COUNT(*) AS orders"
                + " FROM " + table
                + " WHERE event_date >= ?"
                + " AND event_time >= ?"
                + " AND is_order = TRUE"
                + " GROUP BY product_id"
                + " ORDER BY revenue DESC"
                + " LIMIT ?";

        long started = System.nanoTime();
        List<Responses.TopProduct> products = new ArrayList<>();

        try (Connection connection = connection();
             PreparedStatement statement = connection.prepareStatement(sql)) {

            statement.setQueryTimeout(properties.getHive().getQueryTimeoutSeconds());
            statement.setMaxRows(rows);
            // Bound as strings rather than java.sql.Date / java.sql.Timestamp: those convert
            // through the JVM's default time zone, and the warehouse is written by a Spark job
            // pinned to spark.sql.session.timeZone=UTC. A container in Asia/Kolkata would silently
            // shift every bound by five and a half hours.
            statement.setString(1, bounds.partitionLowerDateLiteral());
            statement.setString(2, bounds.lowerBoundLiteral());
            statement.setInt(3, rows);

            try (ResultSet rs = statement.executeQuery()) {
                int rank = 1;
                while (rs.next()) {
                    BigDecimal revenue = money(rs.getBigDecimal("revenue"));
                    long orders = rs.getLong("orders");
                    products.add(new Responses.TopProduct(
                            rank++,
                            rs.getString("product_id"),
                            revenue,
                            rs.getLong("units"),
                            orders,
                            orders == 0L
                                    ? money(BigDecimal.ZERO)
                                    : revenue.divide(BigDecimal.valueOf(orders),
                                            OrderEvent.MONEY_SCALE, RoundingMode.HALF_UP)));
                }
            }
        } catch (SQLException e) {
            log.warn("Hive top-products query failed: {}", e.getMessage());
            throw new BackendUnavailableException("hive",
                    "Hive is unreachable or the query failed: " + e.getMessage(), e);
        }

        long elapsed = (System.nanoTime() - started) / 1_000_000L;
        DataStatus status = products.isEmpty() ? DataStatus.NO_DATA : DataStatus.OK;
        String message = products.isEmpty()
                ? "Hive answered, but " + table + " holds no revenue-bearing orders in the last "
                        + bounds.hours() + " hours. The archive query may not have run yet."
                : products.size() + " products over the last " + bounds.hours()
                        + " hours (" + bounds.partitionDaysSpanned() + " partition day(s) scanned).";

        return new Responses.TopProducts(status, message, Json.format(now), bounds.hours(),
                bounds.lowerBoundLiteral(), bounds.partitionLowerDateLiteral(), table, false,
                elapsed, products);
    }

    /**
     * A cheap round trip used by the Hive health indicator.
     *
     * @return how long the validation query took in milliseconds
     * @throws BackendUnavailableException when Hive does not answer
     */
    public long probe() {
        long started = System.nanoTime();
        try (Connection connection = connection();
             PreparedStatement statement = connection.prepareStatement(
                     properties.getHive().getValidationQuery())) {
            statement.setQueryTimeout(Math.max(1, properties.getHive().getConnectionTimeoutMillis() / 1000));
            try (ResultSet rs = statement.executeQuery()) {
                rs.next();
            }
        } catch (SQLException e) {
            throw new BackendUnavailableException("hive", "Hive probe failed: " + e.getMessage(), e);
        }
        return (System.nanoTime() - started) / 1_000_000L;
    }

    /**
     * @return whether the batch path is switched on
     */
    public boolean isEnabled() {
        return properties.getHive().isEnabled();
    }

    /**
     * @return the JDBC URL, for the health indicator's details
     */
    public String jdbcUrl() {
        return properties.getHive().getJdbcUrl();
    }

    private Connection connection() throws SQLException {
        DataSource ds = dataSource.getIfAvailable();
        if (ds == null) {
            throw new BackendUnavailableException("hive",
                    "The Hive connection pool is not configured (analytics.hive.enabled=false).", null);
        }
        return ds.getConnection();
    }

    private static BigDecimal money(BigDecimal raw) {
        // Hive returns DECIMAL(12,2) for the revenue column, but a SUM widens the type and some
        // driver versions hand back a different scale. Normalising here keeps the wire format at
        // scale 2 exactly, as the contract requires, without ever going through a double.
        return raw == null
                ? BigDecimal.ZERO.setScale(OrderEvent.MONEY_SCALE, RoundingMode.UNNECESSARY)
                : raw.setScale(OrderEvent.MONEY_SCALE, RoundingMode.HALF_UP);
    }

    private static String requireSafeTable(String table) {
        if (table == null || !SAFE_TABLE.matcher(table).matches()) {
            throw new IllegalArgumentException(
                    "Configured table name is not a plain [db.]table identifier: " + table);
        }
        return table;
    }
}
