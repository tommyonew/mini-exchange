package dev.miniexchange.infrastructure.config;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import jakarta.servlet.ServletException;
import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.stream.Stream;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.http.converter.json.Jackson2ObjectMapperBuilder;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

/** Which requests the filter of section 5.1 refuses, and what it answers. */
@ExtendWith(OutputCaptureExtension.class)
class RefuseForeignRequestFilterTest {

    private static final ObjectMapper JSON = Jackson2ObjectMapperBuilder.json()
            .featuresToDisable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS).build();

    /** It has nanoseconds, as the clock of some systems. The reply shows microseconds. */
    private static final Clock CLOCK =
            Clock.fixed(Instant.parse("2026-12-25T03:00:00.123456789Z"), ZoneOffset.UTC);

    private final MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/v1/orders/123/cancel");
    private final MockHttpServletResponse response = new MockHttpServletResponse();
    private final MockFilterChain rest = new MockFilterChain();

    @Nested
    class Host {

        @ParameterizedTest
        @ValueSource(strings = {"127.0.0.1:8080", "localhost:8080", "127.0.0.1", "localhost", "127.0.0.1:1",
            "localhost:65535", "LocalHost:8080"})
        void should_pass_when_host_names_this_computer(String host) throws Exception {
            request.addHeader("Host", host);

            assertPasses();
        }

        /** The service listens on 127.0.0.1 only, so no other spelling is needed, also not one that means the same. */
        @ParameterizedTest
        @ValueSource(strings = {"evil.example:8080", "evil.example", "127.0.0.1.example.com:8080",
            "localhost.example.com:8080", "localhost.:8080", "127.0.0.1.:8080", "127.0.0.2:8080", "127.1:8080",
            "2130706433:8080", "0.0.0.0:8080", "[::1]:8080", "[::ffff:127.0.0.1]:8080", ""})
        void should_refuse_when_host_has_another_name(String host) throws Exception {
            request.addHeader("Host", host);

            assertRefuses("The host name of the request is not 127.0.0.1 or localhost");
        }

        /** The server name would say localhost here. Tomcat also makes one up when an HTTP/1.0 request has no Host. */
        @Test
        void should_refuse_when_there_is_no_host() throws Exception {
            assertThat(request.getServerName()).isEqualTo("localhost");

            assertRefuses("The host name of the request is not 127.0.0.1 or localhost");
        }

        /** The value comes from outside. It could break the line or fill the log. */
        @Test
        void should_log_one_line_without_the_host_when_it_refuses(CapturedOutput log) throws Exception {
            request.addHeader("Host", "evil.example:8080");

            send();

            assertThat(linesOfTheFilter(log)).singleElement().asString().contains(" INFO ",
                    "A request is refused with 403 REQUEST_NOT_ALLOWED: The host name of the request is not");
            assertThat(log).doesNotContain("evil");
        }
    }

    /** A browser writes the origin of a page in small letters, and it leaves out the usual port 80. */
    @Nested
    class Origin {

        @ParameterizedTest
        @CsvSource({"127.0.0.1:8080, http://127.0.0.1:8080", "localhost:8080, http://localhost:8080",
            "localhost:41234, http://localhost:41234", "LOCALHOST:8080, http://localhost:8080",
            "localhost:8080, HTTP://LocalHost:8080", "localhost, http://localhost", "localhost:80, http://localhost"})
        void should_pass_when_origin_is_the_service_itself(String host, String origin) throws Exception {
            request.addHeader("Host", host);
            request.addHeader("Origin", origin);

            assertPasses();
        }

        /** Only the exact text of our own origin passes. So no trick with the parts of an address can work. */
        @ParameterizedTest
        @ValueSource(strings = {"https://evil.example", "null", "", "https://127.0.0.1:8080", "http://localhost:8080",
            "http://127.0.0.1:3000", "http://127.0.0.1", "http://127.0.0.1:80808", "http://127.0.0.1.example.com:8080",
            "http://127.0.0.1:8080.example.com", "http://127.0.0.1:8080@example.com", "http://127.0.0.1:8080/",
            "http://example.com/http://127.0.0.1:8080", "http://example.com#http://127.0.0.1:8080", "127.0.0.1:8080",
            "http://127.0.0.1:8080 https://evil.example", "http://127.0.0.1:8080, https://evil.example"})
        void should_refuse_when_origin_is_anything_else(String origin) throws Exception {
            request.addHeader("Host", "127.0.0.1:8080");
            request.addHeader("Origin", origin);

            assertRefuses("The request comes from another web page");
        }

        /** No browser sends two. So nobody knows which one is true. */
        @ParameterizedTest
        @ValueSource(strings = {"https://evil.example", "null", "http://127.0.0.1:8080"})
        void should_refuse_when_there_are_two_origins(String second) throws Exception {
            request.addHeader("Host", "127.0.0.1:8080");
            request.addHeader("Origin", "http://127.0.0.1:8080");
            request.addHeader("Origin", second);

            assertRefuses("The request comes from another web page");
        }

        @Test
        void should_log_one_line_without_the_origin_when_it_refuses(CapturedOutput log) throws Exception {
            request.addHeader("Host", "127.0.0.1:8080");
            request.addHeader("Origin", "https://evil.example");

            send();

            assertThat(linesOfTheFilter(log)).singleElement().asString().contains(" INFO ",
                    "A request is refused with 403 REQUEST_NOT_ALLOWED: The request comes from another web page");
            assertThat(log).doesNotContain("evil");
        }
    }

    /** A browser says with it where a request comes from. */
    @Nested
    class SecFetchSite {

        /** The user has typed the address, or the page belongs to this computer. */
        @ParameterizedTest
        @ValueSource(strings = {"none", "same-origin", "same-site"})
        void should_pass_when_site_is_not_foreign(String site) throws Exception {
            request.addHeader("Host", "127.0.0.1:8080");
            request.addHeader("Sec-Fetch-Site", site);

            assertPasses();
        }

        @ParameterizedTest
        @ValueSource(strings = {"cross-site", "Cross-Site"})
        void should_refuse_when_site_is_foreign(String site) throws Exception {
            request.addHeader("Host", "127.0.0.1:8080");
            request.addHeader("Sec-Fetch-Site", site);

            assertRefuses("The request comes from another web site");
        }

        @Test
        void should_refuse_when_one_of_two_sites_is_foreign() throws Exception {
            request.addHeader("Host", "127.0.0.1:8080");
            request.addHeader("Sec-Fetch-Site", "same-origin");
            request.addHeader("Sec-Fetch-Site", "cross-site");

            assertRefuses("The request comes from another web site");
        }
    }

    private void assertPasses() throws ServletException, IOException {
        send();

        assertThat(rest.getRequest()).isSameAs(request);
        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(response.getContentAsString()).isEmpty();
    }

    /** Nothing behind the filter sees the request, so nothing can be stored. */
    private void assertRefuses(String message) throws ServletException, IOException {
        send();

        assertThat(response.getStatus()).isEqualTo(403);
        assertThat(rest.getRequest()).isNull();
        assertThat(response.getContentType()).isEqualTo("application/json");
        assertThat(response.getContentAsString()).isEqualTo("{\"code\":\"REQUEST_NOT_ALLOWED\",\"message\":\""
                + message + "\",\"timestamp\":\"2026-12-25T03:00:00.123456Z\"}");
    }

    private void send() throws ServletException, IOException {
        new RefuseForeignRequestFilter(CLOCK, JSON).doFilter(request, response, rest);
    }

    private static Stream<String> linesOfTheFilter(CapturedOutput log) {
        return log.toString().lines().filter(line -> line.contains("RefuseForeignRequestFilter "));
    }
}
