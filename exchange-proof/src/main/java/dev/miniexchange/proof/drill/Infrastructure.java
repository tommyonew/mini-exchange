package dev.miniexchange.proof.drill;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartition;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/**
 * PostgreSQL and Kafka from compose.yaml, section 6.3. Containers that run already are used and left running, but a
 * round deletes the data in them. The others are started, and removed at the end.
 */
public final class Infrastructure implements AutoCloseable {

    private static final Duration COMMAND_LIMIT = Duration.ofSeconds(120);
    private static final String TOPIC = "order-command";

    /** Kafka reads -1 as the end. */
    private static final long END_OF_THE_PARTITION = -1;

    /**
     * Removes the given services when its input ends. The input is a pipe from this JVM, so this also happens after a
     * kill of the JVM. Without names, Docker would remove all services, so then it does nothing.
     */
    private static final String REMOVE_AT_THE_END = """
            trap '' INT TERM HUP
            cat
            [ $# -eq 0 ] || docker compose --file "$0" down --volumes "$@"
            """;

    private final Path file;
    private final Duration commandLimit;
    private final Process remover;

    /** Returns when both are healthy. */
    public Infrastructure() throws IOException, InterruptedException {
        this(findComposeFile(), COMMAND_LIMIT);
    }

    Infrastructure(Path file, Duration commandLimit) throws IOException, InterruptedException {
        this.file = file;
        this.commandLimit = commandLimit;
        List<String> running = compose("ps", "--services", "--status", "running").lines().toList();
        List<String> command = new ArrayList<>(List.of("sh", "-c", REMOVE_AT_THE_END, file.toString()));
        Stream.of("postgres", "kafka").filter(service -> !running.contains(service)).forEach(command::add);
        remover = new ProcessBuilder(command).redirectOutput(Redirect.DISCARD).redirectError(Redirect.DISCARD).start();
        compose("up", "--detach", "--wait");
    }

    /**
     * Gives a new connection each time. So it also works after a restart of PostgreSQL. A query that hangs ends after
     * 60 seconds, because the time limit of a test cannot interrupt it.
     */
    public DataSource database() {
        return new DriverManagerDataSource(
                "jdbc:postgresql://127.0.0.1:15432/exchange?socketTimeout=60", "exchange", "exchange");
    }

    /** Step 1 of a round: no table and no message is left, always both (trap T16). No service may run. */
    public void clear() throws ExecutionException, InterruptedException {
        new JdbcTemplate(database()).execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public");
        deleteMessages();
    }

    /** The service makes the topic at its first start. Before that, there is nothing to delete. */
    void deleteMessages() throws ExecutionException, InterruptedException {
        try (Admin kafka = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:19092"))) {
            if (kafka.listTopics().names().get().contains(TOPIC)) {
                TopicDescription topic = kafka.describeTopics(List.of(TOPIC)).allTopicNames().get().get(TOPIC);
                kafka.deleteRecords(topic.partitions().stream().collect(Collectors.toMap(
                        partition -> new TopicPartition(TOPIC, partition.partition()),
                        partition -> RecordsToDelete.beforeOffset(END_OF_THE_PARTITION)))).all().get();
            }
        }
    }

    /** All tables as SQL, the evidence of a red round. */
    String dumpTables() throws IOException, InterruptedException {
        return compose("exec", "--no-TTY", "postgres", "pg_dump", "--username=exchange", "exchange");
    }

    @Override
    public void close() throws IOException, InterruptedException {
        remover.getOutputStream().close();
        if (!remover.waitFor(commandLimit.toMillis(), TimeUnit.MILLISECONDS) || remover.exitValue() != 0) {
            throw new IllegalStateException("The containers of " + file + " are not removed");
        }
    }

    /** Runs docker compose and returns what it prints. */
    private String compose(String... arguments) throws IOException, InterruptedException {
        List<String> command = new ArrayList<>(List.of("docker", "compose", "--file", file.toString()));
        command.addAll(List.of(arguments));
        Path output = Files.createTempFile("compose", ".txt");
        try {
            Process process = new ProcessBuilder(command)
                    .redirectErrorStream(true).redirectOutput(output.toFile()).start();
            if (!process.waitFor(commandLimit.toMillis(), TimeUnit.MILLISECONDS) || process.exitValue() != 0) {
                throw new IllegalStateException(command + " failed: " + Files.readString(output));
            }
            return Files.readString(output);
        } finally {
            Files.delete(output);
        }
    }

    /** The tests run in the folder of their module, and the file is in the root of the repository. */
    private static Path findComposeFile() {
        return Stream.iterate(Path.of("").toAbsolutePath(), folder -> folder != null, Path::getParent)
                .map(folder -> folder.resolve("compose.yaml")).filter(Files::exists).findFirst().orElseThrow();
    }
}
