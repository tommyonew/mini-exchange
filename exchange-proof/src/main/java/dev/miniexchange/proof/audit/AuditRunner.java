package dev.miniexchange.proof.audit;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.transaction.PlatformTransactionManager;

/** Runs the ten queries of audit.sql, section 6.1. */
public class AuditRunner {

    private static final Pattern START_OF_A_QUERY = Pattern.compile("^(?=-- I)", Pattern.MULTILINE);

    private final JdbcOperations jdbc;
    private final List<Query> queries;

    public AuditRunner(JdbcOperations jdbc, PlatformTransactionManager transactions) {
        this.jdbc = jdbc;
        this.queries = START_OF_A_QUERY.splitAsStream(readFile()).map(Query::of).toList();
    }

    AuditRunner(JdbcOperations jdbc, PlatformTransactionManager transactions, String file) {
        this(jdbc, transactions);
    }

    /** Correct data gives an empty list. */
    public List<AuditFinding> audit() {
        return queries.stream().flatMap(this::findings).toList();
    }

    private Stream<AuditFinding> findings(Query query) {
        return jdbc.queryForList(query.sql(), String.class).stream()
                .map(detail -> new AuditFinding(query.id(), detail));
    }

    private static String readFile() {
        try {
            return new ClassPathResource("audit.sql").getContentAsString(StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** The first line stays in the SQL as a comment, so an error of the database shows which query it was. */
    private record Query(String id, String sql) {

        static Query of(String text) {
            return new Query(text.replaceFirst("(?s)^-- (I\\d+) .*", "$1"), text);
        }
    }
}
