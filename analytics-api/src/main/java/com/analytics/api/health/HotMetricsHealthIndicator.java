package com.analytics.api.health;

import com.analytics.api.config.AnalyticsProperties;
import com.analytics.api.model.DataStatus;
import com.analytics.api.model.Responses;
import com.analytics.api.service.BackendUnavailableException;
import com.analytics.api.service.HotMetricsService;
import com.analytics.api.service.RedisMetricsRepository;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.stereotype.Component;

import java.util.Objects;

/**
 * Reports on the hot path: Redis reachable, and metrics actually arriving.
 *
 * <h2>Why this exists next to Boot's own {@code redis} indicator</h2>
 * {@code spring-boot-starter-data-redis} already contributes an indicator that pings Redis. That
 * answers "is the server up", which is necessary and not sufficient: a perfectly healthy Redis with
 * no {@code metrics:*} keys means the pipeline is dead, and a health endpoint that reports UP in
 * that state is telling an operator the opposite of what is true. This contributor is registered
 * under the id {@code hotMetrics} — deliberately not {@code redis}, which would replace Boot's bean
 * rather than sit beside it — and reports on data flow.
 *
 * <h2>Why staleness is not DOWN</h2>
 * An empty or stale cache reports {@code DEGRADED}, a custom status mapped to HTTP 200 in
 * {@code application.yml}. Reporting DOWN would make the container healthcheck kill an API that is
 * working perfectly and correctly saying "the upstream has stopped". Restarting this service would
 * not restart the Spark job, so the restart loop would achieve nothing except hiding the real
 * problem. Redis being unreachable <i>is</i> DOWN: that one this service cannot serve around.
 */
@Component("hotMetrics")
public class HotMetricsHealthIndicator implements HealthIndicator {

    /** Status used when the API is fine but its upstream data is not flowing. */
    public static final String DEGRADED = "DEGRADED";

    private final RedisMetricsRepository repository;
    private final HotMetricsService service;
    private final AnalyticsProperties properties;

    /**
     * Creates the indicator.
     *
     * @param repository for the liveness probe
     * @param service    for the freshness figures
     * @param properties for the threshold
     */
    public HotMetricsHealthIndicator(RedisMetricsRepository repository,
                                     HotMetricsService service,
                                     AnalyticsProperties properties) {
        this.repository = Objects.requireNonNull(repository, "repository must not be null");
        this.service = Objects.requireNonNull(service, "service must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
    }

    @Override
    public Health health() {
        if (!repository.ping()) {
            return Health.down()
                    .withDetail("backend", "redis")
                    .withDetail("reason", "Redis did not answer. The realtime endpoints cannot serve.")
                    .build();
        }

        try {
            Responses.RealtimeRevenue revenue = service.revenue(null, null,
                    properties.getMetrics().getDefaultLookbackMinutes());
            Health.Builder builder = revenue.status() == DataStatus.OK
                    ? Health.up()
                    : Health.status(DEGRADED);
            return builder
                    .withDetail("backend", "redis")
                    .withDetail("dataStatus", revenue.status().name())
                    .withDetail("message", revenue.message())
                    .withDetail("newestWindowStart", String.valueOf(revenue.freshness().newestWindowStart()))
                    .withDetail("stalenessSeconds", String.valueOf(revenue.freshness().stalenessSeconds()))
                    .withDetail("stalenessThresholdSeconds",
                            revenue.freshness().stalenessThresholdSeconds())
                    .withDetail("keysScanned", revenue.freshness().keysScanned())
                    .build();
        } catch (BackendUnavailableException e) {
            return Health.down(e).withDetail("backend", "redis").build();
        }
    }
}
