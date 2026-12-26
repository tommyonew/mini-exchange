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
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Runs the ten queries of audit.sql, section 6.1, in one read-only transaction. A caller that has a transaction already
 * gets the audit inside of it, so a test can plant an error and roll it back. The two objects must use one DataSource.
 */
public class AuditRunner {

    private static final List<String> IDS = List.of("I1", "I2", "I3", "I4", "I5", "I6", "I7", "I8", "I9", "I10");
    private static final Pattern START_OF_A_QUERY = Pattern.compile("^(?=-- I)", Pattern.MULTILINE);

    private final JdbcOperations jdbc;
    private final TransactionTemplate snapshot;
    private final List<Query> queries;

    public AuditRunner(JdbcOperations jdbc, PlatformTransactionManager transactions) {
        this(jdbc, transactions, readFile());
    }

    AuditRunner(JdbcOperations jdbc, PlatformTransactionManager transactions, String file) {
        this.jdbc = jdbc;
        this.snapshot = new TransactionTemplate(transactions);
        this.snapshot.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        this.snapshot.setReadOnly(true);
        this.queries = cut(file);
    }

    /** Correct data gives an empty list. */
    public List<AuditFinding> audit() {
        return snapshot.execute(status -> queries.stream().flatMap(this::findings).toList());
    }

    private Stream<AuditFinding> findings(Query query) {
        return jdbc.queryForList(query.sql(), String.class).stream()
                .map(detail -> new AuditFinding(query.id(), detail));
    }

    /** A lost query would make the audit look clean, so a file with any other list of ids is an error. */
    private static List<Query> cut(String file) {
        List<Query> queries = START_OF_A_QUERY.splitAsStream(file).map(Query::of).toList();
        List<String> ids = queries.stream().map(Query::id).toList();
        if (!ids.equals(IDS)) {
            throw new IllegalStateException("audit.sql must have the queries I1 to I10, but it has " + ids);
        }
        return queries;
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
