package dev.miniexchange.application.port.in;

/** Returns the number of commands to send again. */
public interface ReopenPendingUseCase {

    int execute();
}
