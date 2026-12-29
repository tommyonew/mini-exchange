package dev.miniexchange.adapter.in.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.http.MediaType.APPLICATION_JSON;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.miniexchange.infrastructure.config.JsonConfig;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcBuilderCustomizer;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.web.servlet.assertj.MvcTestResult;

/** The parts of the service that WebMvcTest does not load by itself. */
@TestConfiguration
@Import({ExchangeWebMapperImpl.class, JsonConfig.class})
class WebTestSetup {

    private static final ObjectMapper JSON = new ObjectMapper();

    /** It has nanoseconds, as the clock of some systems. The replies show microseconds. */
    @Bean
    Clock clock() {
        return Clock.fixed(Instant.parse("2026-12-25T03:00:00.123456789Z"), ZoneOffset.UTC);
    }

    /** Every HTTP client sends this header, only MockMvc does not. */
    @Bean
    MockMvcBuilderCustomizer hostOfThisComputer() {
        return requests -> requests.defaultRequest(get("/").header("Host", "localhost"));
    }

    /** The body has these three fields and no other. */
    static void assertError(MvcTestResult reply, int status, String code, String message) {
        assertThat(reply).hasStatus(status).hasContentType(APPLICATION_JSON).bodyJson().isStrictlyEqualTo("""
                { "code": "%s", "message": "%s", "timestamp": "2026-12-25T03:00:00.123456Z" }"""
                .formatted(code, message));
    }

    /** The reply 500 of section 5.2. It is the same for every error, so it shows nothing of the service. */
    static void assertUnknown(MvcTestResult reply) {
        assertError(reply, 500, "INTERNAL_ERROR", "The result is unknown. Send the same request again");
    }

    /** The same request with another value in one field. The value is JSON. */
    static String change(String request, String field, String value) throws JsonProcessingException {
        ObjectNode changed = (ObjectNode) JSON.readTree(request);
        changed.set(field, JSON.readTree(value));
        return changed.toString();
    }

    static String remove(String request, String field) throws JsonProcessingException {
        ObjectNode changed = (ObjectNode) JSON.readTree(request);
        changed.remove(field);
        return changed.toString();
    }
}
