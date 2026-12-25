package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.ClaimPartitionUseCase;
import dev.miniexchange.application.port.in.PartitionClaim;
import dev.miniexchange.application.port.out.EnginePartitionPort;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Takes a partition from an older engine, section 4.8. */
@Service
@RequiredArgsConstructor
public class ClaimPartitionService implements ClaimPartitionUseCase {

    private final EnginePartitionPort partitions;

    @Override
    @Transactional
    public PartitionClaim execute(int partitionId) {
        // The claim waits for a running batch of the older engine. So it comes first, and the orders show that batch.
        long epoch = partitions.claim(partitionId);
        return new PartitionClaim(epoch, partitions.findLiveOrders(partitionId));
    }
}
