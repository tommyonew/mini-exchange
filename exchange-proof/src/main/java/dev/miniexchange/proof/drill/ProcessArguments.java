package dev.miniexchange.proof.drill;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;

/**
 * What a process was started with. On Linux, Java shows no argument at all when the command line is longer than one
 * page of memory, and the class path of the service is. So this reads the file of the system there.
 */
final class ProcessArguments {

    private static final String END_OF_WORD = "\0";

    private ProcessArguments() {
    }

    /** Without the command itself. A process that has ended has none. */
    static Stream<String> of(ProcessHandle process) {
        Path line = Path.of("/proc", String.valueOf(process.pid()), "cmdline");
        if (!Files.exists(line)) {
            return process.info().arguments().stream().flatMap(Stream::of);
        }
        try {
            String words = new String(Files.readAllBytes(line), StandardCharsets.UTF_8);
            return Stream.of(words.split(END_OF_WORD)).skip(1);
        } catch (IOException e) {
            // The process has ended since the check above.
            return Stream.empty();
        }
    }
}
