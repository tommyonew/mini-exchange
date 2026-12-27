-- I1 Every ledger transaction has lines, and they sum to zero for each asset.
SELECT ref AS detail FROM ledger_txn t WHERE NOT EXISTS (SELECT 1 FROM ledger_entry e WHERE e.txn_ref = t.ref)
UNION ALL
SELECT txn_ref || ' ' || asset || ' ' || SUM(amount) FROM ledger_entry GROUP BY txn_ref, asset HAVING SUM(amount) <> 0;

-- I2 Stored balances equal the sum of the ledger lines.
SELECT account_id || ' ' || asset AS detail
FROM (SELECT account_id, asset,
             COALESCE(SUM(amount) FILTER (WHERE bucket = 'AVAILABLE'), 0) AS available,
             COALESCE(SUM(amount) FILTER (WHERE bucket = 'HELD'), 0)      AS held
      FROM ledger_entry GROUP BY account_id, asset) l
FULL JOIN balance b USING (account_id, asset)
WHERE COALESCE(l.available, 0) <> COALESCE(b.available, 0) OR COALESCE(l.held, 0) <> COALESCE(b.held, 0);

-- I3 No account except EXTERNAL is below zero.
SELECT account_id || ' ' || asset AS detail FROM balance WHERE account_id <> 0 AND (available < 0 OR held < 0);

-- I4 The filled quantity of each order equals the sum of its trades.
SELECT o.id || ' filled ' || o.filled_quantity || ' traded ' || COALESCE(t.quantity, 0) AS detail
FROM orders o
LEFT JOIN (SELECT order_id, SUM(quantity) AS quantity
           FROM (SELECT maker_order_id AS order_id, quantity FROM trade
                 UNION ALL
                 SELECT taker_order_id, quantity FROM trade) x
           GROUP BY order_id) t ON t.order_id = o.id
WHERE o.filled_quantity <> COALESCE(t.quantity, 0);

-- I5 What is held equals what the live orders still need.
SELECT account_id || ' ' || asset AS detail
FROM (SELECT account_id, CASE side WHEN 'BUY' THEN 'IDR' ELSE symbol END AS asset,
             SUM((quantity - filled_quantity) * CASE side WHEN 'BUY' THEN limit_price ELSE 1 END) AS held
      FROM orders WHERE status IN ('ACCEPTED', 'OPEN', 'PARTIALLY_FILLED') GROUP BY 1, 2) n
FULL JOIN (SELECT account_id, asset, held FROM balance WHERE account_id <> 0) b USING (account_id, asset)
WHERE COALESCE(n.held, 0) <> COALESCE(b.held, 0);

-- I6 The ledger holds exactly the lines that the deposits, orders and trades call for. Nothing is missing, nothing is extra.
WITH need AS (
    SELECT id, account_id, CASE side WHEN 'BUY' THEN 'IDR' ELSE symbol END AS asset,
           CASE side WHEN 'BUY' THEN limit_price ELSE 1 END AS unit, quantity, filled_quantity, status
    FROM orders),
fill AS (
    SELECT 'TRADE:' || t.partition_id || ':' || t.seq || ':' || t.fill_no AS ref, t.symbol, t.price, t.quantity,
           b.account_id AS buyer, b.limit_price AS buy_limit, s.account_id AS seller
    FROM trade t
    JOIN orders b ON b.id IN (t.maker_order_id, t.taker_order_id) AND b.side = 'BUY'
    JOIN orders s ON s.id IN (t.maker_order_id, t.taker_order_id) AND s.side = 'SELL'),
expected AS (
    SELECT 'DEPOSIT:' || deposit_id AS ref, 0 AS account_id, asset, 'AVAILABLE' AS bucket, -amount AS amount FROM deposit
    UNION ALL SELECT 'DEPOSIT:' || deposit_id, account_id, asset, 'AVAILABLE', amount FROM deposit
    UNION ALL SELECT 'HOLD:' || id, account_id, asset, 'AVAILABLE', -unit * quantity FROM need
    UNION ALL SELECT 'HOLD:' || id, account_id, asset, 'HELD', unit * quantity FROM need
    UNION ALL SELECT 'RELEASE:' || id, account_id, asset, 'HELD', -unit * (quantity - filled_quantity) FROM need WHERE status = 'CANCELLED'
    UNION ALL SELECT 'RELEASE:' || id, account_id, asset, 'AVAILABLE', unit * (quantity - filled_quantity) FROM need WHERE status = 'CANCELLED'
    UNION ALL SELECT ref, buyer,  'IDR',  'HELD',      -buy_limit * quantity FROM fill
    UNION ALL SELECT ref, seller, 'IDR',  'AVAILABLE', price * quantity FROM fill
    UNION ALL SELECT ref, buyer,  'IDR',  'AVAILABLE', (buy_limit - price) * quantity FROM fill WHERE buy_limit > price
    UNION ALL SELECT ref, seller, symbol, 'HELD',      -quantity FROM fill
    UNION ALL SELECT ref, buyer,  symbol, 'AVAILABLE', quantity FROM fill),
actual AS (
    SELECT txn_ref AS ref, account_id, asset, bucket, amount FROM ledger_entry)
SELECT 'missing ' || ref || ' ' || asset || ' ' || amount AS detail FROM (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) m
UNION ALL
SELECT 'extra ' || ref || ' ' || asset || ' ' || amount FROM (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) x;

-- I7 Every trade is legal: maker's price, both limits respected, opposite sides, different accounts, maker came first.
SELECT t.partition_id || ':' || t.seq || ':' || t.fill_no AS detail
FROM trade t JOIN orders m ON m.id = t.maker_order_id JOIN orders k ON k.id = t.taker_order_id
WHERE NOT COALESCE(t.price = m.limit_price
      AND CASE k.side WHEN 'BUY' THEN t.price <= k.limit_price ELSE t.price >= k.limit_price END
      AND m.side <> k.side AND m.account_id <> k.account_id
      AND m.symbol = t.symbol AND k.symbol = t.symbol
      AND m.engine_seq < k.engine_seq AND k.engine_seq = t.seq, false);

-- I8 No symbol has a resting buy at or above a resting sell.
SELECT symbol AS detail FROM orders WHERE status IN ('OPEN', 'PARTIALLY_FILLED') GROUP BY symbol
HAVING MAX(limit_price) FILTER (WHERE side = 'BUY') >= MIN(limit_price) FILTER (WHERE side = 'SELL');

-- I9 Each order has one PLACE command. It was applied once if the order left ACCEPTED, else never. Sequences have no gaps.
SELECT 'order ' || o.id AS detail
FROM orders o JOIN instrument i ON i.symbol = o.symbol
LEFT JOIN outbox x ON x.event_id = 'PLACE:' || o.id
LEFT JOIN processed_event p ON p.event_id = 'PLACE:' || o.id
WHERE x.id IS NULL OR (o.status = 'ACCEPTED') <> (p.event_id IS NULL)
   OR (p.event_id IS NOT NULL AND (p.seq <> o.engine_seq OR p.partition_id <> i.partition_id))
UNION ALL
SELECT 'partition ' || e.partition_id
FROM engine_partition e LEFT JOIN processed_event p USING (partition_id)
GROUP BY e.partition_id, e.last_seq
HAVING COUNT(p.seq) <> e.last_seq OR COALESCE(MAX(p.seq), 0) <> e.last_seq OR COALESCE(MIN(p.seq), 1) <> 1;

-- I10 An order whose cancel was applied is not live any more.
SELECT 'order ' || o.id AS detail FROM orders o JOIN processed_event p ON p.event_id = 'CANCEL:' || o.id
WHERE o.status IN ('ACCEPTED', 'OPEN', 'PARTIALLY_FILLED');
