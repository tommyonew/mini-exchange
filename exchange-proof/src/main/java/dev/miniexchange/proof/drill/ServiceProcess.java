package dev.miniexchange.proof.drill;

import dev.miniexchange.proof.drill.CrashAspect.Point;
import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.Writer;
import java.net.BindException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;

/**
 * The service as its own Java process, section 6.3. It ends at the latest when the JVM of the drill ends, also when it
 * is paused at that moment.
 */
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
public final class ServiceProcess implements AutoCloseable {

    private static final String JAVA = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    private static final String HOST = "127.0.0.1";
    private static final int PORT = 8080;

    /** Drill P4 runs a second service next to the first one. It needs a port and a name for Kafka of its own. */
    private static final int SECOND_PORT = 8081;
    private static final Map<String, String> SECOND_NAME = Map.of("EXCHANGE_INSTANCE", "exchange-2");
    private static final Duration START_LIMIT = Duration.ofSeconds(60);
    private static final Duration KILL_LIMIT = Duration.ofSeconds(60);
    private static final Duration TICK = Duration.ofMillis(100);

    /** The space shows that the whole number is there. */
    private static final Pattern SENT_AGAIN = Pattern.compile("The sweeper has marked (\\d+) ");

    /**
     * A paused service cannot notice the end of its drill. So this script pauses it and waits for the wake-up. It says
     * when it runs, and it gets one line for the pause and one for the wake-up. Its input is a pipe from this JVM. When
     * that ends first, also by a kill, the script kills the service.
     */
    private static final String PAUSE = """
            trap '' INT TERM HUP
            echo
            read pause || exit
            kill -STOP "$0"
            if read wake; then
                kill -CONT "$0"
            else
                case $(ps -o state= -p "$0") in T*) kill -KILL "$0" ;; esac
            fi
            """;

    /** What a drill wants to know at the moment of the pause. */
    interface Look {

        void look() throws IOException;
    }

    private final Process process;
    private final Path log;
    private final int port;

    /** The script of the last pause. */
    private Optional<Process> pause = Optional.empty();

    /** Also finds a service that somebody else started, and one that is paused. */
    static void requireNone() throws IOException {
        for (int port : List.of(PORT, SECOND_PORT)) {
            try (ServerSocket socket = new ServerSocket()) {
                socket.bind(new InetSocketAddress(HOST, port));
            } catch (BindException e) {
                throw new IllegalStateException("A service runs already on port " + port
                        + ". Stop it before a drill" + findOldDrills(), e);
            }
        }
    }

    /** It cannot tell whether their drill still runs. Without the -9, a service that a drill has paused would stay. */
    private static String findOldDrills() {
        return ProcessHandle.allProcesses().filter(process -> process.info().arguments().stream().flatMap(Stream::of)
                        .anyMatch(DrillApplication.class.getName()::equals))
                .map(service -> ". If another drill still runs, wait for its end. If not, a drill has left this one: "
                        + "kill -9 " + service.pid()).collect(Collectors.joining());
    }

    /** Returns at once. The settings go on top of application.yaml, for example --exchange.sweeper.tick=2s. */
    public static ServiceProcess start(Path log, String... settings) throws IOException {
        return start(log, PORT, Map.of(), Stream.of(settings));
    }

    /** For drill P4. The first service may still run, or be paused. */
    public static ServiceProcess startSecond(Path log, String... settings) throws IOException {
        return start(log, SECOND_PORT, SECOND_NAME,
                Stream.concat(Stream.of(settings), Stream.of("--server.port=" + SECOND_PORT)));
    }

    private static ServiceProcess start(Path log, int port, Map<String, String> environment, Stream<String> settings)
            throws IOException {
        List<String> command = new ArrayList<>(List.of(
                JAVA, "-Xmx512m", "-cp", classPathWithoutTests(), DrillApplication.class.getName()));
        settings.forEach(command::add);
        ProcessBuilder service = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile());
        service.environment().putAll(environment);
        return new ServiceProcess(service.start(), log, port);
    }

    /** The scan of the service would also find the components of the tests, for example ExchangeSteps. */
    private static String classPathWithoutTests() {
        return Arrays.stream(System.getProperty("java.class.path").split(File.pathSeparator))
                .filter(entry -> !entry.matches(".*(test-classes/?|-tests\\.jar)"))
                .collect(Collectors.joining(File.pathSeparator));
    }

    URI address() {
        return URI.create("http://" + HOST + ":" + port);
    }

    /** Returns at once when the service was ready before, also when it is dead now. */
    public void awaitReady() throws IOException, InterruptedException {
        long start = System.nanoTime();
        while (find(DrillApplication.READY).isEmpty()) {
            if (diesWithin(TICK) || System.nanoTime() - start > START_LIMIT.toNanos()) {
                throw new IllegalStateException("The service is not ready: " + this);
            }
        }
    }

    /** Returns what the crash point says about the call that died. Any other end is an error, and so is no end. */
    public String awaitCrash(Point point, Duration limit) throws IOException, InterruptedException {
        boolean dead = diesWithin(limit);
        Optional<String> call = find(CrashAspect.sign(point));
        if (!dead || process.exitValue() != CrashAspect.EXIT_CODE || call.isEmpty()) {
            throw new IllegalStateException("No crash at " + point + ": " + this);
        }
        return call.get();
    }

    /** Waits. The service must go on for this time. */
    public void runFor(Duration time) throws InterruptedException {
        if (diesWithin(time)) {
            throw new IllegalStateException("The service has ended by itself: " + this);
        }
    }

    /** A kill -9 from outside, as in drill R. The caller looks at the exit code, which shows whether it has worked. */
    public void kill() throws InterruptedException {
        if (!process.isAlive()) {
            throw new IllegalStateException("The service has ended before the kill: " + this);
        }
        process.destroyForcibly().waitFor(KILL_LIMIT.toMillis(), TimeUnit.MILLISECONDS);
    }

    /** A kill -STOP. The service stands still until its wake-up, as in a long pause of its JVM. */
    public void pause() throws IOException, InterruptedException {
        pause(() -> { });
    }

    /** The look comes just before the signal, so nearly nothing can happen between the two. */
    void pause(Look look) throws IOException, InterruptedException {
        Process script = new ProcessBuilder("sh", "-c", PAUSE, String.valueOf(pid())).start();
        pause = Optional.of(script);
        script.inputReader().readLine();
        look.look();
        sendLine(script);
        long start = System.nanoTime();
        while (!state().startsWith("T")) {
            if (diesWithin(TICK) || System.nanoTime() - start > KILL_LIMIT.toNanos()) {
                throw new IllegalStateException("The service is not paused: " + this);
            }
        }
    }

    private static void sendLine(Process script) throws IOException {
        Writer line = script.outputWriter();
        line.write(System.lineSeparator());
        line.flush();
    }

    /** A kill -CONT. The same process goes on where it was. */
    public void wakeUp() throws IOException, InterruptedException {
        Process script = pause.orElseThrow();
        sendLine(script);
        if (script.waitFor() != 0) {
            throw new IllegalStateException("The service is not woken: " + this);
        }
    }

    /** As ps shows it. While the service stands still, it begins with T. */
    String state() throws IOException {
        Process ps = new ProcessBuilder("ps", "-o", "state=", "-p", String.valueOf(pid())).start();
        try (BufferedReader state = ps.inputReader()) {
            return state.lines().collect(Collectors.joining()).trim();
        }
    }

    long pid() {
        return process.pid();
    }

    /** From the log. The service has a counter too, but that is gone when the service is dead. */
    long commandsSentAgain() throws IOException {
        return findLines("The sweeper has marked").stream().map(SENT_AGAIN::matcher).filter(Matcher::find)
                .mapToLong(number -> Long.parseLong(number.group(1))).sum();
    }

    /** Waits for the end of the service, at most for the given time. */
    boolean diesWithin(Duration time) throws InterruptedException {
        return process.waitFor(time.toMillis(), TimeUnit.MILLISECONDS);
    }

    /** The rest of the first line in the log that has this text. */
    private Optional<String> find(String text) throws IOException {
        return findLines(text).stream().map(line -> line.substring(line.indexOf(text) + text.length())).findFirst();
    }

    /** The lines in the log that have this text. */
    List<String> findLines(String text) throws IOException {
        // Every byte is a character here. So a line that is only half written is no error.
        return Files.readString(log, StandardCharsets.ISO_8859_1).lines().filter(line -> line.contains(text)).toList();
    }

    /** A kill -9. A paused service would not react to anything else. The script must not live longer than it. */
    @Override
    public void close() throws InterruptedException {
        pause.ifPresent(Process::destroyForcibly);
        process.destroyForcibly().waitFor();
    }

    @Override
    public String toString() {
        return (process.isAlive() ? "it runs" : "exit code " + process.exitValue()) + ", see " + log;
    }
}
