package dev.miniexchange.infrastructure.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.miniexchange.api.ErrorResponse;
import dev.miniexchange.domain.exception.ErrorCode;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.time.Clock;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Refuses what a web page in a browser on this computer could send, section 5.1. It runs before everything else, so a
 * refused request has stored nothing. It writes the reply itself, because GlobalExceptionHandler sees only the errors
 * of the controllers. Neither the reply nor the log shows a header, because its value comes from outside.
 */
@Slf4j
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
@RequiredArgsConstructor
class RefuseForeignRequestFilter extends OncePerRequestFilter {

    private static final int USUAL_PORT = 80;

    private final Clock clock;
    private final ObjectMapper json;

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain rest)
            throws ServletException, IOException {
        Optional<String> objection = findObjection(request);
        if (objection.isPresent()) {
            refuse(response, objection.get());
        } else {
            rest.doFilter(request, response);
        }
    }

    private static Optional<String> findObjection(HttpServletRequest request) {
        if (!isForThisComputer(request)) {
            return Optional.of("The host name of the request is not 127.0.0.1 or localhost");
        }
        if (comesFromAnotherPage(request)) {
            return Optional.of("The request comes from another web page");
        }
        if (comesFromAnotherSite(request)) {
            return Optional.of("The request comes from another web site");
        }
        return Optional.empty();
    }

    /** Without a Host, which HTTP/1.0 allows, Tomcat says that the server name is localhost. */
    private static boolean isForThisComputer(HttpServletRequest request) {
        String name = request.getServerName();
        return request.getHeader(HttpHeaders.HOST) != null
                && ("127.0.0.1".equals(name) || "localhost".equalsIgnoreCase(name));
    }

    /** A browser sends one Origin at most. It is compared as a whole, so no trick with its parts can work. */
    private static boolean comesFromAnotherPage(HttpServletRequest request) {
        List<String> origins = Collections.list(request.getHeaders(HttpHeaders.ORIGIN));
        return !origins.isEmpty() && (origins.size() > 1 || !origins.get(0).equalsIgnoreCase(originOf(request)));
    }

    /** What a browser sends for a page of this service. It leaves out the usual port. */
    private static String originOf(HttpServletRequest request) {
        String address = request.getScheme() + "://" + request.getServerName();
        return request.getServerPort() == USUAL_PORT ? address : address + ":" + request.getServerPort();
    }

    /** It also finds a request without an Origin, for example for a picture or after a click on a link. */
    private static boolean comesFromAnotherSite(HttpServletRequest request) {
        return Collections.list(request.getHeaders("Sec-Fetch-Site")).stream().anyMatch("cross-site"::equalsIgnoreCase);
    }

    private void refuse(HttpServletResponse response, String reason) throws IOException {
        ErrorCode code = ErrorCode.REQUEST_NOT_ALLOWED;
        log.info("A request is refused with {} {}: {}", HttpServletResponse.SC_FORBIDDEN, code, reason);
        response.setStatus(HttpServletResponse.SC_FORBIDDEN);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        json.writeValue(response.getOutputStream(),
                new ErrorResponse(code.name(), reason, clock.instant().truncatedTo(ChronoUnit.MICROS)));
    }
}
