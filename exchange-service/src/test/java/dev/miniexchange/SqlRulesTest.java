package dev.miniexchange;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/** Reads the source files, because the SQL is text and the compiler does not know it. */
class SqlRulesTest {

    private static final Path SOURCES = Path.of("src", "main", "java");
    private static final Path LEDGER_REPOSITORY =
            SOURCES.resolve("dev/miniexchange/adapter/out/persistence/LedgerJdbcRepository.java");

    private static final Pattern JOINED_STRINGS = Pattern.compile("\"\\s*\\+\\s*\"");
    private static final Pattern LEDGER_WRITE = Pattern.compile(
            "\\b(insert\\s+into|update|delete\\s+from|merge\\s+into|truncate(\\s+table)?|copy)\\s+(only\\s+)?"
                    + "(public\\s*\\.\\s*)?[\\\\\"]*(ledger_txn|ledger_entry|balance)\\b",
            Pattern.CASE_INSENSITIVE);

    @Test
    void should_allow_ledger_writes_only_in_ledger_repository() throws IOException {
        List<Path> sources = javaSources();
        assertThat(sources).as("source files of the service").isNotEmpty();

        assertThat(sources)
                .filteredOn(source -> !source.equals(LEDGER_REPOSITORY))
                .filteredOn(SqlRulesTest::writesLedger)
                .as("classes with SQL that writes the ledger or the balances")
                .isEmpty();
    }

    private static List<Path> javaSources() throws IOException {
        try (Stream<Path> files = Files.walk(SOURCES)) {
            return files.filter(file -> file.toString().endsWith(".java")).toList();
        }
    }

    private static boolean writesLedger(Path source) {
        try {
            String code = JOINED_STRINGS.matcher(Files.readString(source)).replaceAll("");
            return LEDGER_WRITE.matcher(code).find();
        } catch (IOException e) {
            throw new AssertionError("Cannot read " + source, e);
        }
    }
}
