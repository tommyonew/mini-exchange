package dev.miniexchange.application.port.in;

public interface ClaimPartitionUseCase {

    PartitionClaim execute(int partitionId);
}
