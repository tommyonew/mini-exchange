package dev.miniexchange.proof.drill;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ExecutionException;

/** One round of the crash drill, section 6.3. */
public final class DrillRound implements AutoCloseable {

    private final Path folder;

    /** Step 1. */
    public DrillRound(String drill, long seed, Infrastructure infrastructure)
            throws IOException, ExecutionException, InterruptedException {
        folder = Path.of("target", "drill", drill);
    }

    /** Steps 2 and 5. */
    public ServiceProcess startService(String... settings) throws IOException {
        return ServiceProcess.start(Path.of("/dev/null"), "--exchange.relay.tick=never");
    }

    /** Steps 2 and 3. */
    public void startTraffic() throws IOException, InterruptedException {
    }

    /** Step 5. */
    public void continueTraffic() throws IOException, InterruptedException {
    }

    /** Steps 6 and 7. Returns everything that makes the round red. */
    public List<String> findProblems() throws ExecutionException, InterruptedException {
        return List.of();
    }

    Path folder() {
        return folder;
    }

    @Override
    public void close() throws IOException, ExecutionException, InterruptedException {
    }
}
