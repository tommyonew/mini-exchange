package dev.miniexchange.proof.audit;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.JdbcTransactionManager;

/** An audit that lost a query would look clean. So the runner refuses the file before it asks the database. */
class AuditRunnerTest {

    private static final String TEN_QUERIES = IntStream.rangeClosed(1, 10)
            .mapToObj(number -> "-- I" + number + " Rule " + number + ".\nSELECT 'row' AS detail;\n")
            .collect(Collectors.joining("\n"));

    @Test
    void should_accept_the_file_when_it_has_the_ten_queries_in_order() {
        assertThatCode(() -> runner(TEN_QUERIES)).doesNotThrowAnyException();
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "\n", "SELECT 'row' AS detail;", "-- I", "-- I1"})
    void should_refuse_the_file_when_it_has_no_query(String file) {
        assertThatItRefuses(file);
    }

    @ParameterizedTest
    @ValueSource(strings = {"-- I1 Rule 1.", "-- I4 Rule 4.", "-- I10 Rule 10."})
    void should_refuse_the_file_when_the_first_line_of_a_query_is_missing(String firstLine) {
        assertThatItRefuses(TEN_QUERIES.replace(firstLine + "\n", ""));
    }

    @Test
    void should_refuse_the_file_when_the_last_query_is_cut_off() {
        assertThatItRefuses(TEN_QUERIES.substring(0, TEN_QUERIES.indexOf("-- I10")));
    }

    @Test
    void should_refuse_the_file_when_a_query_comes_twice() {
        assertThatItRefuses(TEN_QUERIES.replace("-- I4 ", "-- I3 "));
        assertThatItRefuses(TEN_QUERIES + "-- I10 Rule 10.\nSELECT 'row' AS detail;\n");
    }

    @Test
    void should_refuse_the_file_when_it_has_an_unknown_query() {
        assertThatItRefuses(TEN_QUERIES + "-- I11 Rule 11.\nSELECT 'row' AS detail;\n");
    }

    @Test
    void should_refuse_the_file_when_two_queries_changed_places() {
        assertThatItRefuses(TEN_QUERIES.replace("-- I4 ", "-- Ix ").replace("-- I5 ", "-- I4 ")
                .replace("-- Ix ", "-- I5 "));
    }

    private static void assertThatItRefuses(String file) {
        assertThatThrownBy(() -> runner(file)).isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith("audit.sql must have the queries I1 to I10, but it has ");
    }

    /** No test here reaches the database, so there is none. */
    private static AuditRunner runner(String file) {
        return new AuditRunner(new JdbcTemplate(), new JdbcTransactionManager(), file);
    }
}
