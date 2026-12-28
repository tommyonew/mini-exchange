-- What the database knows about one step, as one JSON object. The three times come from k6: the first request, the last
-- request, and the last reply. They and the times of the orders come from the clock of the same computer.
SELECT json_build_object(
    'orders', (SELECT count(*) FROM orders),
    'trades', (SELECT count(*) FROM trade),
    -- The orders that waited for the engine when the last request was sent.
    'backlog', (SELECT count(*) FROM orders WHERE accepted_at <= :lastSent AND processed_at > :lastSent),
    'wait_ms', (
        SELECT percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM processed_at - accepted_at) * 1000) AS wait_ms
        FROM orders WHERE accepted_at BETWEEN :stepStart AND :stepEnd
    ));
