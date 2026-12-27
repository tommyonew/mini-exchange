package dev.miniexchange.proof.drill;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.sql.DataSource;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartition;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/**
 * PostgreSQL and Kafka from compose.yaml, section 6.3. Containers that exist already are used and stay, but a round
 * deletes the data in them. One that is stopped is started, and it runs afterwards. The others are created, and removed
 * at the end.
 */
@Slf4j
public final class Infrastructure implements AutoCloseable {

    /** The first start downloads about 390 MB. Ten minutes are enough from 6 Mbit/s on. */
    private static final Duration COMMAND_LIMIT = Duration.ofMinutes(10);
    private static final String TOPIC = "order-command";

    /** Kafka reads -1 as the end. */
    private static final long END_OF_THE_PARTITION = -1;

    /**
     * Removes the given services when its input ends. The input is a pipe from this JVM, so this also happens after a
     * kill of the JVM. A first line says that the start is over. Without it, the start can still be under way, and it
     * would create containers after the removal. So it is ended, and then Docker gets time for the last request that it
     * got. With a busy disk, one request took up to 5 seconds. Without names, Docker would remove all services, so then
     * nothing is removed.
     */
    private static final String REMOVE_AT_THE_END = """
            trap '' INT TERM HUP
            mark=$1
            shift
            if read started; then
                cat
            else
                pkill -KILL -f "$mark up"
                sleep 15
            fi
            [ $# -eq 0 ] || docker compose --file "$0" down --volumes "$@"
            """;

    /** Each command of a start and of a removal has a mark with the process id of its drill. */
    private static final String MARK = "drill-%d-%s";
    private static final Pattern MARK_FORMAT = Pattern.compile("drill-(\\d+)-[0-9a-f-]{36}");

    private final Path file;
    private final Process remover;

    /** Returns when both are healthy. */
    public Infrastructure() throws IOException, InterruptedException {
        this(findComposeFile(), COMMAND_LIMIT);
    }

    Infrastructure(Path file, Duration startLimit) throws IOException, InterruptedException {
        this.file = file;
        awaitOldRemovals(startLimit);
        log.info("Waits until PostgreSQL and Kafka of {} are healthy, at most {} seconds. The first time, Docker "
                + "downloads about 390 MB", file, startLimit.toSeconds());
        // No service has this profile, so it changes nothing. It only marks the start of this drill.
        String mark = MARK.formatted(ProcessHandle.current().pid(), UUID.randomUUID());
        List<String> existing = compose(COMMAND_LIMIT, "ps", "--services", "--all").lines().toList();
        List<String> command = new ArrayList<>(List.of("sh", "-c", REMOVE_AT_THE_END, file.toString(), mark));
        Stream.of("postgres", "kafka").filter(service -> !existing.contains(service)).forEach(command::add);
        remover = new ProcessBuilder(command).redirectOutput(Redirect.DISCARD).redirectError(Redirect.DISCARD).start();
        try {
            compose(startLimit, "--profile", mark, "up", "--detach", "--wait");
            remover.outputWriter().write("started" + System.lineSeparator());
            remover.outputWriter().flush();
        } catch (IllegalStateException | IOException | InterruptedException e) {
            try (Infrastructure failed = this) {
                throw e;
            }
        }
    }

    /**
     * The containers of a killed drill are still there until its removal is over, and that takes at least 15 seconds
     * after a kill during the start. This drill would take them for those of somebody else, and lose them in a round.
     */
    private static void awaitOldRemovals(Duration limit) throws InterruptedException {
        CompletableFuture<?>[] removals = ProcessHandle.allProcesses().filter(Infrastructure::isFromAKilledDrill)
                .map(ProcessHandle::onExit).toArray(CompletableFuture[]::new);
        if (removals.length == 0) {
            return;
        }
        log.info("A drill was killed. Waits until its containers are removed, at most {} seconds", limit.toSeconds());
        try {
            CompletableFuture.allOf(removals).get(limit.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("The containers of a killed drill are not removed after " + limit, e);
        }
    }

    private static boolean isFromAKilledDrill(ProcessHandle command) {
        return command.info().arguments().stream().flatMap(Stream::of).map(MARK_FORMAT::matcher)
                .filter(Matcher::matches).map(mark -> Long.parseLong(mark.group(1)))
                .anyMatch(drill -> ProcessHandle.of(drill).isEmpty());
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

    public String kill(String service) throws IOException, InterruptedException {
        return "";
    }

    public void start(String service) throws IOException, InterruptedException {
    }

    public void loseKafkaData() throws IOException, InterruptedException {
    }

    /** All tables as SQL, the evidence of a red round. */
    String dumpTables() throws IOException, InterruptedException {
        // This waits for a container that is paused. Docker would refuse the command there.
        new JdbcTemplate(database()).execute("SELECT 1");
        return compose(COMMAND_LIMIT, "exec", "--no-TTY", "postgres", "pg_dump", "--username=exchange", "exchange");
    }

    @Override
    public void close() throws IOException, InterruptedException {
        remover.outputWriter().close();
        if (!remover.waitFor(COMMAND_LIMIT.toMillis(), TimeUnit.MILLISECONDS) || remover.exitValue() != 0) {
            throw new IllegalStateException("The containers of " + file + " are not removed");
        }
    }

    /** Runs docker compose and returns what it prints. No command goes on after its time limit. */
    private String compose(Duration limit, String... arguments) throws IOException, InterruptedException {
        List<String> command = new ArrayList<>(List.of("docker", "compose", "--file", file.toString()));
        command.addAll(List.of(arguments));
        Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        CompletableFuture<String> output = CompletableFuture.supplyAsync(
                () -> process.inputReader().lines().collect(Collectors.joining(System.lineSeparator())));
        boolean ended;
        try {
            ended = process.waitFor(limit.toMillis(), TimeUnit.MILLISECONDS);
        } finally {
            end(process);
        }
        if (!ended || process.exitValue() != 0) {
            throw new IllegalStateException(command + (ended ? " failed: " : " took longer than " + limit + ": ")
                    + output.join());
        }
        return output.join();
    }

    /** Docker runs compose as a child, and a kill of the parent alone would leave the child. */
    private static void end(Process process) {
        Stream.concat(process.descendants(), Stream.of(process.toHandle())).toList().forEach(command -> {
            command.destroyForcibly();
            command.onExit().join();
        });
    }

    /** The tests run in the folder of their module, and the file is in the root of the repository. */
    private static Path findComposeFile() {
        return Stream.iterate(Path.of("").toAbsolutePath(), folder -> folder != null, Path::getParent)
                .map(folder -> folder.resolve("compose.yaml")).filter(Files::exists).findFirst().orElseThrow();
    }
}
