package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.application.port.out.CountBacklogPort;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class BacklogJdbcRepository implements CountBacklogPort {

    private static final String COUNT_WAITING = """
            SELECT count(*) FROM orders WHERE status = 'ACCEPTED';
            """;

    private final NamedParameterJdbcTemplate jdbc;

    @Override
    public long countWaiting() {
        return jdbc.queryForObject(COUNT_WAITING, Map.of(), Long.class);
    }
}
