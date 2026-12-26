package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.application.port.out.CountBacklogPort;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class BacklogJdbcRepository implements CountBacklogPort {

    private final NamedParameterJdbcTemplate jdbc;

    @Override
    public long countWaiting() {
        return 0;
    }
}
