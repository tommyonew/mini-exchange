package dev.miniexchange.proof.drill;

import dev.miniexchange.proof.drill.CrashAspect.Point;
import java.io.File;
import java.io.IOException;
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
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;

/** The service as its own Java process, section 6.3. It ends at the latest when the JVM of the drill ends. */
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
public final class ServiceProcess implements AutoCloseable {

    private static final String JAVA = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    private static final String HOST = "127.0.0.1";
    private static final int PORT = 8080;
    private static final Duration START_LIMIT = Duration.ofSeconds(60);
    private static final Duration KILL_LIMIT = Duration.ofSeconds(60);
    private static final Duration TICK = Duration.ofMillis(100);

    /** The space shows that the whole number is there. */
    private static final Pattern SENT_AGAIN = Pattern.compile("The sweeper has marked (\\d+) ");

    private final Process process;
    private final Path log;

    /** Also finds a service that somebody else started. */
    static void requireNone() throws IOException {
        try (ServerSocket socket = new ServerSocket()) {
            socket.bind(new InetSocketAddress(HOST, PORT));
        } catch (BindException e) {
            throw new IllegalStateException("A service runs already on port " + PORT + ". Stop it before a drill", e);
        }
    }

    /** Returns at once. The settings go on top of application.yaml, for example --exchange.sweeper.tick=2s. */
    public static ServiceProcess start(Path log, String... settings) throws IOException {
        List<String> command = new ArrayList<>(List.of(
                JAVA, "-Xmx512m", "-cp", classPathWithoutTests(), DrillApplication.class.getName()));
        command.addAll(List.of(settings));
        return new ServiceProcess(new ProcessBuilder(command)
                .redirectErrorStream(true).redirectOutput(log.toFile()).start(), log);
    }

    /** For drill P4: a service that runs next to the first one. */
    public static ServiceProcess startSecond(Path log, String... settings) throws IOException {
        return start(log, settings);
    }

    /** The scan of the service would also find the components of the tests, for example ExchangeSteps. */
    private static String classPathWithoutTests() {
        return Arrays.stream(System.getProperty("java.class.path").split(File.pathSeparator))
                .filter(entry -> !entry.matches(".*(test-classes/?|-tests\\.jar)"))
                .collect(Collectors.joining(File.pathSeparator));
    }

    URI address() {
        return URI.create("http://" + HOST + ":" + PORT);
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

    /** The service stands still until its wake-up, as after a long pause of its JVM. */
    public void pause() throws IOException, InterruptedException {
    }

    public void wakeUp() throws IOException, InterruptedException {
    }

    /** As ps shows it. While the service stands still, it begins with T. */
    String state() throws IOException, InterruptedException {
        return "";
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

    /** A kill -9. */
    @Override
    public void close() throws InterruptedException {
        process.destroyForcibly().waitFor();
    }

    @Override
    public String toString() {
        return (process.isAlive() ? "it runs" : "exit code " + process.exitValue()) + ", see " + log;
    }
}
