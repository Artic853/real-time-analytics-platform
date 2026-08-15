package com.analytics.api.health;

import com.analytics.api.service.BackendUnavailableException;
import com.analytics.api.service.QueryService;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.stereotype.Component;

import java.util.Objects;

/**
 * Reports on the batch path, separately from everything else.
 *
 * <h2>Why Hive gets its own contributor, and why it is never DOWN</h2>
 * The two halves of this API fail independently. The realtime endpoints read Redis; the batch
 * endpoints read Hive. A HiveServer2 outage — which, in a warehouse, is an ordinary event: a
 * restart, a metastore upgrade, a busy cluster — must not take the live dashboard with it.
 *
 * <p>Two things make that true. First, this is a distinct contributor with its own id, so
 * {@code /actuator/health} shows exactly which backend is unhappy instead of one aggregate word.
 * Second, it reports the custom status {@code DEGRADED} rather than {@code DOWN}, and
 * {@code application.yml} maps {@code DEGRADED} to HTTP 200 and excludes this contributor from the
 * {@code readiness} group. The consequences are concrete:
 *
 * <ul>
 *   <li>The compose and Kubernetes healthchecks poll {@code /actuator/health} and keep passing, so
 *       a Hive outage does not restart-loop a working API.</li>
 *   <li>Kubernetes readiness — which is what removes a pod from a Service — is driven by the
 *       {@code readiness} group, which contains the hot path and not Hive. A pod that can still
 *       serve the live dashboard stays in the load balancer.</li>
 *   <li>The status is still visible, and still not {@code UP}. Nothing is being hidden; it is being
 *       reported at the right severity.</li>
 * </ul>
 *
 * <p>A probe opens a pooled connection and runs the validation query, so it exercises the whole
 * path — driver, pool, Thrift transport, HiveServer2 session — rather than just checking that a
 * bean exists.
 */
@Component("hive")
public class HiveHealthIndicator implements HealthIndicator {

    private final QueryService queryService;

    /**
     * Creates the indicator.
     *
     * @param queryService the batch query path
     */
    public HiveHealthIndicator(QueryService queryService) {
        this.queryService = Objects.requireNonNull(queryService, "queryService must not be null");
    }

    @Override
    public Health health() {
        if (!queryService.isEnabled()) {
            return Health.status(HotMetricsHealthIndicator.DEGRADED)
                    .withDetail("backend", "hive")
                    .withDetail("reason", "The batch query path is switched off "
                            + "(analytics.hive.enabled=false). Realtime endpoints are unaffected.")
                    .build();
        }
        try {
            long millis = queryService.probe();
            return Health.up()
                    .withDetail("backend", "hive")
                    .withDetail("jdbcUrl", queryService.jdbcUrl())
                    .withDetail("probeMillis", millis)
                    .build();
        } catch (BackendUnavailableException e) {
            return Health.status(HotMetricsHealthIndicator.DEGRADED)
                    .withDetail("backend", "hive")
                    .withDetail("jdbcUrl", queryService.jdbcUrl())
                    .withDetail("reason", e.getMessage())
                    .withDetail("impact", "Batch endpoints return UNAVAILABLE. The realtime "
                            + "dashboard reads Redis and is unaffected.")
                    .build();
        }
    }
}
