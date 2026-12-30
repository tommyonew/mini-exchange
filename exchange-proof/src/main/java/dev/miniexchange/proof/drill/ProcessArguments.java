package dev.miniexchange.proof.drill;

import java.util.stream.Stream;

/** What a process was started with. */
final class ProcessArguments {

    private ProcessArguments() {
    }

    /** Without the command itself. A process that has ended has none. */
    static Stream<String> of(ProcessHandle process) {
        return process.info().arguments().stream().flatMap(Stream::of);
    }
}
