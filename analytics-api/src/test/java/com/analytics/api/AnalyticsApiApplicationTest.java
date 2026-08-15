package com.analytics.api;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.web.servlet.MockMvc;

import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Verifies the application context starts.
 *
 * <p>This test doubles as the reference for the Spring Boot 4 testing conventions the API agent
 * must follow:
 *
 * <ul>
 *   <li>{@code @AutoConfigureMockMvc} is <b>required</b>. In Boot 3 a plain {@code @SpringBootTest}
 *       gave you a MockMvc bean; in Boot 4 it does not, and omitting this annotation produces a
 *       "no qualifying bean of type MockMvc" failure that reads like a wiring mistake.</li>
 *   <li>It also <b>moved package</b>. Boot 4's modularisation split the test auto-configurations
 *       out of {@code spring-boot-test-autoconfigure}, so it is now
 *       {@code org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc};
 *       {@code org.springframework.boot.test.autoconfigure.web.servlet} no longer exists. Verified
 *       against the Boot 4.1.0 javadoc, where the old path returns 404.</li>
 *   <li>Mocking uses {@code @MockitoBean} / {@code @MockitoSpyBean} from
 *       {@code org.springframework.test.context.bean.override.mockito}. {@code @MockBean} and
 *       {@code @SpyBean} were removed in Boot 4 and will not compile.</li>
 * </ul>
 *
 * <p>No Redis or Hive connection is made here: Lettuce connects lazily, so the context can start
 * without a live backing service. Anything that actually touches Redis or Hive belongs in an
 * {@code *IT} test driven by Testcontainers.
 */
@SpringBootTest
@AutoConfigureMockMvc
class AnalyticsApiApplicationTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    @DisplayName("the application context loads")
    void contextLoads() {
        assertNotNull(mockMvc, "MockMvc requires @AutoConfigureMockMvc in Spring Boot 4");
    }
}
