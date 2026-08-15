package com.analytics.api;

import com.analytics.api.config.AnalyticsProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/**
 * Entry point for the analytics REST and WebSocket API.
 *
 * <p>The service is implemented; see {@code docs/API.md} for the endpoint list and the wire shapes,
 * and {@code src/main/resources/static/index.html} for the dashboard it serves.
 *
 * <p>Responsibilities:
 * <ul>
 *   <li>Serve hot windowed metrics out of Redis, read with the key layout defined by
 *       {@link com.analytics.common.Metrics#redisKey()} so the streaming job and this service
 *       cannot drift apart.</li>
 *   <li>Serve historical aggregates over Hive JDBC for the batch query path.</li>
 *   <li>Push live metric updates to the dashboard over WebSocket.</li>
 *   <li>Expose liveness and readiness through Actuator; docker-compose healthchecks depend on
 *       {@code /actuator/health}.</li>
 * </ul>
 *
 * <p><b>Spring Boot 4 notes for whoever implements this.</b> These are behaviour changes from 3.x
 * that silently break code written against older examples:
 * <ul>
 *   <li>The web starter is {@code spring-boot-starter-webmvc}, not {@code spring-boot-starter-web}.</li>
 *   <li>Jackson 3 is the default binding. Its group is {@code tools.jackson} and its packages are
 *       {@code tools.jackson.*}, not {@code com.fasterxml.jackson.*}.</li>
 *   <li>{@code @MockBean} and {@code @SpyBean} were removed. Use {@code @MockitoBean} and
 *       {@code @MockitoSpyBean} from {@code org.springframework.test.context.bean.override.mockito}.</li>
 *   <li>{@code @SpringBootTest} no longer auto-configures MockMvc. Add
 *       {@code @AutoConfigureMockMvc} explicitly or the injected MockMvc will not exist.</li>
 * </ul>
 *
 * @see com.analytics.common.Metrics the contract this API serves
 */
@SpringBootApplication
@EnableConfigurationProperties(AnalyticsProperties.class)
public class AnalyticsApiApplication {

    /**
     * Boots the application.
     *
     * @param args command line arguments
     */
    public static void main(String[] args) {
        SpringApplication.run(AnalyticsApiApplication.class, args);
    }
}
