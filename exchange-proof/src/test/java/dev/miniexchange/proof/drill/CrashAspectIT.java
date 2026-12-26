package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.support.IntegrationTest;
import java.util.stream.Stream;
import org.aspectj.lang.annotation.Aspect;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

/**
 * ExchangeApplication scans dev.miniexchange, so it would also find a component of this module. The crash settings are
 * here, because without them the aspect is missing anyway.
 */
@TestPropertySource(properties = {"drill.crash.point=K2", "drill.crash.calls=1"})
@DirtiesContext
class CrashAspectIT extends IntegrationTest {

    @Autowired
    private ApplicationContext service;

    @Test
    void should_not_be_in_the_normal_service_when_the_crash_settings_are_there() {
        assertThat(service.getBeanNamesForAnnotation(Aspect.class)).isEmpty();
        assertThat(Stream.of(service.getBeanDefinitionNames()).map(service::getType).map(String::valueOf))
                .anyMatch(type -> type.contains("dev.miniexchange.adapter.out.persistence.LedgerJdbcRepository"))
                .noneMatch(type -> type.contains("dev.miniexchange.proof"));
    }
}
