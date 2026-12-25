package dev.miniexchange.domain.exception;

public class PartitionFencedException extends ExchangeException {

    public PartitionFencedException(String message) {
        super(ErrorCode.PARTITION_FENCED, message);
    }
}
