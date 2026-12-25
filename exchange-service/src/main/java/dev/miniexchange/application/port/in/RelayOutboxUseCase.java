package dev.miniexchange.application.port.in;

/** Returns the number of commands sent. */
public interface RelayOutboxUseCase {

    int execute();
}
