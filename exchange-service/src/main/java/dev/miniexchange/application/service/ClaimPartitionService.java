package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.ClaimPartitionUseCase;
import dev.miniexchange.application.port.in.PartitionClaim;
import dev.miniexchange.application.port.out.EnginePartitionPort;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class ClaimPartitionService implements ClaimPartitionUseCase {

    private final EnginePartitionPort partitions;

    @Override
    public PartitionClaim execute(int partitionId) {
        return new PartitionClaim(0, List.of());
    }
}
