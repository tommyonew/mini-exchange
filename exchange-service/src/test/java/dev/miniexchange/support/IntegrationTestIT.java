package dev.miniexchange.support;

import static org.assertj.core.api.Assertions.assertThat;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;

/** What the other integration tests may expect from their base class. */
class IntegrationTestIT extends IntegrationTest {

    @Autowired
    private Flyway flyway;

    @Autowired
    private TestRestTemplate http;

    @Test
    void should_start_the_service_when_database_is_empty() {
        assertThat(flyway.info().applied())
                .extracting(migration -> migration.getScript())
                .containsExactly("V1__init.sql", "V2__seed.sql");
        assertThat(http.getForObject("/actuator/health", String.class)).contains("\"status\":\"UP\"");
    }
}
