package dev.miniexchange.application.port.in;

public interface SettleBatchUseCase {

    /**
     * Throws PartitionFencedException when another engine took over. After any exception, nothing of the batch is
     * stored, but the engine of the command may be ahead of the database. So the caller must not use it again.
     */
    BatchOutcome execute(SettleBatchCommand command);
}
