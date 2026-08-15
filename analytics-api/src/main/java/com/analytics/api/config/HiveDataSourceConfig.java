package com.analytics.api.config;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;

/**
 * The Hive JDBC connection pool.
 *
 * <h2>Why the pool is configured by hand instead of through {@code spring.datasource}</h2>
 * Boot's {@code DataSource} auto-configuration would bind {@code spring.datasource.*} to a single
 * application {@code DataSource} and, with {@code spring-boot-starter-jdbc} present, also switch on
 * transaction management, JDBC health contributors and {@code JdbcTemplate}. None of that is
 * appropriate for HiveServer2: it is a query engine reached over Thrift, not a transactional
 * database, and treating it as the application's primary datastore is how a Hive outage ends up
 * failing an application-wide readiness probe. This bean is named, isolated and injected only where
 * it is needed.
 *
 * <h2>Settings that are deliberate, not defaults</h2>
 * <ul>
 *   <li><b>{@code connectionTestQuery = SELECT 1}.</b> Without it Hikari validates with
 *       {@code Connection.isValid(int)}, which the Hive driver does not implement usefully. The
 *       symptom of leaving it out is a pool that hands out connections whose HiveServer2 session
 *       was already reaped, and a request that fails with a confusing "Invalid SessionHandle"
 *       rather than being retried on a fresh connection.</li>
 *   <li><b>{@code initializationFailTimeout = -1}.</b> The pool must not try to open a connection
 *       at startup. With the default, an unreachable HiveServer2 stops the whole application from
 *       starting — which would mean a Hive outage takes the Redis-backed realtime dashboard down
 *       with it, the exact coupling this service is supposed to avoid. Negative means "do not
 *       validate at construction, fail on first use instead".</li>
 *   <li><b>Small {@code maximumPoolSize}.</b> Each pooled connection is a HiveServer2 session
 *       holding cluster-side resources. A big client pool does not make Hive faster.</li>
 *   <li><b>{@code readOnly} is not set.</b> It would be the honest description of what this pool
 *       does, but {@code HiveConnection.setReadOnly(true)} throws, so setting it converts every
 *       connection acquisition into an exception. The intent is enforced by only ever issuing
 *       {@code SELECT}s, and by the queries all being parameterised constants.</li>
 * </ul>
 *
 * <h2>The dependency risk this module carries</h2>
 * {@code docs/VERSIONS.md} flags {@code hive-jdbc} as this project's largest dependency risk:
 * it drags in Hadoop, Jetty, a second logging backend and older servlet APIs, any of which can
 * collide with Boot 4's managed versions. The exclusions in {@code analytics-api/pom.xml} remove
 * the known offenders and are deliberately left in place.
 *
 * <p><b>If those exclusions ever stop being enough, switch to the {@code standalone} classifier
 * rather than adding more exclusions.</b> {@code hive-jdbc:standalone} shades its transitive tree
 * into one artifact, so the classpath conflict cannot happen at all; the cost is roughly 48 MB in
 * the image and a jar this project cannot audit for CVEs at the dependency level. The plain
 * artifact with exclusions is kept as the default because it keeps the tree visible, but the
 * standalone classifier is the safer choice the moment a {@code LinkageError} or a duplicate SLF4J
 * binding appears — a shaded jar that starts beats a slim one that does not.
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "analytics.hive", name = "enabled", havingValue = "true",
        matchIfMissing = true)
public class HiveDataSourceConfig {

    private static final Logger log = LoggerFactory.getLogger(HiveDataSourceConfig.class);

    /**
     * Builds the Hive connection pool.
     *
     * @param properties the {@code analytics.hive.*} settings
     * @return a lazily-connecting pooled {@link DataSource}
     */
    @Bean(destroyMethod = "close")
    public HikariDataSource hiveDataSource(AnalyticsProperties properties) {
        AnalyticsProperties.Hive hive = properties.getHive();

        HikariConfig config = new HikariConfig();
        config.setPoolName("hive-jdbc");
        config.setJdbcUrl(hive.getJdbcUrl());
        config.setUsername(hive.getUsername());
        config.setPassword(hive.getPassword());
        config.setMaximumPoolSize(hive.getPoolMaxSize());
        // No idle connections held open: a dashboard that nobody is looking at should not be
        // holding HiveServer2 sessions. The cost is a connection setup on the first query after a
        // quiet period, which the cache in front of these queries largely absorbs.
        config.setMinimumIdle(0);
        config.setConnectionTimeout(hive.getConnectionTimeoutMillis());
        config.setValidationTimeout(Math.min(hive.getConnectionTimeoutMillis(), 5_000L));
        config.setIdleTimeout(hive.getIdleTimeoutMillis());
        config.setMaxLifetime(hive.getMaxLifetimeMillis());
        config.setConnectionTestQuery(hive.getValidationQuery());
        config.setInitializationFailTimeout(-1L);
        config.setAutoCommit(true);
        // Hive's driver class, named explicitly so a classpath problem surfaces as a clear
        // "driver not found" at startup rather than as a URL-parsing failure on the first query.
        config.setDriverClassName("org.apache.hive.jdbc.HiveDriver");

        log.info("Hive pool configured for {} (max {} connections, {} ms connect timeout, "
                        + "lazy initialisation so an unreachable HiveServer2 does not block startup)",
                hive.getJdbcUrl(), hive.getPoolMaxSize(), hive.getConnectionTimeoutMillis());

        return new HikariDataSource(config);
    }
}
