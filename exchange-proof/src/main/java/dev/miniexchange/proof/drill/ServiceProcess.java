package dev.miniexchange.proof.drill;

import dev.miniexchange.proof.drill.CrashAspect.Point;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;

/** The service as its own Java process, section 6.3. */
public final class ServiceProcess implements AutoCloseable {

    /** Returns at once. The settings go on top of application.yaml. */
    public static ServiceProcess start(Path log, String... settings) throws IOException {
        return new ServiceProcess();
    }

    public void awaitReady() throws IOException, InterruptedException {
    }

    /** Returns what the crash point says about the call that died. */
    public String awaitCrash(Point point, Duration limit) throws IOException, InterruptedException {
        return "";
    }

    @Override
    public void close() throws InterruptedException {
    }
}
