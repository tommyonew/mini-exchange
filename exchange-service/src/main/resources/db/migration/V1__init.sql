CREATE TABLE account (
    id          BIGINT PRIMARY KEY CHECK (id >= 0),          -- 0 is EXTERNAL, the source of every deposit
    created_at  TIMESTAMPTZ NOT NULL
);

CREATE TABLE deposit (
    deposit_id  VARCHAR(64) PRIMARY KEY,
    account_id  BIGINT      NOT NULL REFERENCES account (id) CHECK (account_id > 0),
    asset       VARCHAR(12) NOT NULL,                        -- 'IDR' or a symbol
    amount      BIGINT      NOT NULL CHECK (amount BETWEEN 1 AND 1000000000000000),
    created_at  TIMESTAMPTZ NOT NULL
);

CREATE TABLE engine_partition (
    partition_id  INT    PRIMARY KEY CHECK (partition_id >= 0),
    epoch         BIGINT NOT NULL DEFAULT 0,                 -- +1 each time an engine takes the partition
    last_seq      BIGINT NOT NULL DEFAULT 0                  -- last sequence number given to a command
);

CREATE TABLE instrument (
    symbol        VARCHAR(12) PRIMARY KEY CHECK (symbol <> 'IDR'),
    partition_id  INT         NOT NULL REFERENCES engine_partition (partition_id)
);

CREATE TABLE orders (
    id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account_id       BIGINT      NOT NULL CHECK (account_id > 0),
    client_order_id  VARCHAR(64) NOT NULL,
    symbol           VARCHAR(12) NOT NULL REFERENCES instrument (symbol),
    side             VARCHAR(4)  NOT NULL CHECK (side IN ('BUY', 'SELL')),
    limit_price      BIGINT      NOT NULL CHECK (limit_price BETWEEN 1 AND 100000000),
    quantity         BIGINT      NOT NULL CHECK (quantity BETWEEN 1 AND 10000000),
    filled_quantity  BIGINT      NOT NULL DEFAULT 0,
    status           VARCHAR(16) NOT NULL DEFAULT 'ACCEPTED',
    engine_seq       BIGINT,                                 -- set once by the engine; this is the time priority
    accepted_at      TIMESTAMPTZ NOT NULL,
    processed_at     TIMESTAMPTZ,
    CONSTRAINT fk_orders_account   FOREIGN KEY (account_id) REFERENCES account (id)
);
CREATE INDEX ix_orders_waiting ON orders (accepted_at)        WHERE status = 'ACCEPTED';
CREATE INDEX ix_orders_book    ON orders (symbol, engine_seq) WHERE status IN ('OPEN', 'PARTIALLY_FILLED');

CREATE TABLE outbox (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id      VARCHAR(32) NOT NULL UNIQUE,               -- 'PLACE:<orderId>' or 'CANCEL:<orderId>'
    order_id      BIGINT      NOT NULL REFERENCES orders (id),
    partition_id  INT         NOT NULL,
    message_key   VARCHAR(12) NOT NULL,                      -- the symbol
    payload       TEXT        NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL,
    published_at  TIMESTAMPTZ
);
CREATE INDEX ix_outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
CREATE INDEX ix_outbox_order       ON outbox (order_id);

CREATE TABLE processed_event (
    event_id      VARCHAR(32) PRIMARY KEY,
    partition_id  INT         NOT NULL,
    seq           BIGINT      NOT NULL,
    processed_at  TIMESTAMPTZ NOT NULL,
    UNIQUE (partition_id, seq)
);

CREATE TABLE trade (
    partition_id    INT         NOT NULL,
    seq             BIGINT      NOT NULL,                    -- sequence number of the incoming (taker) order
    fill_no         INT         NOT NULL CHECK (fill_no >= 1),
    symbol          VARCHAR(12) NOT NULL REFERENCES instrument (symbol),
    maker_order_id  BIGINT      NOT NULL REFERENCES orders (id),
    taker_order_id  BIGINT      NOT NULL REFERENCES orders (id),
    price           BIGINT      NOT NULL CHECK (price > 0),
    quantity        BIGINT      NOT NULL CHECK (quantity > 0),
    executed_at     TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (partition_id, seq, fill_no)
);

CREATE TABLE ledger_txn (
    ref         VARCHAR(80) NOT NULL,                        -- 'HOLD:123', 'TRADE:2:1045:1', 'RELEASE:123', 'DEPOSIT:abc'
    kind        VARCHAR(8)  NOT NULL CHECK (kind IN ('DEPOSIT', 'HOLD', 'TRADE', 'RELEASE')),
    created_at  TIMESTAMPTZ NOT NULL,
    CHECK (ref LIKE kind || ':%')
);

CREATE TABLE ledger_entry (
    txn_ref     VARCHAR(80) NOT NULL,
    line_no     INT         NOT NULL,
    account_id  BIGINT      NOT NULL REFERENCES account (id),
    asset       VARCHAR(12) NOT NULL,
    bucket      VARCHAR(9)  NOT NULL CHECK (bucket IN ('AVAILABLE', 'HELD')),
    amount      BIGINT      NOT NULL CHECK (amount <> 0),
    PRIMARY KEY (txn_ref, line_no)
);

CREATE TABLE balance (
    account_id  BIGINT      NOT NULL REFERENCES account (id),
    asset       VARCHAR(12) NOT NULL,
    available   BIGINT      NOT NULL DEFAULT 0,
    held        BIGINT      NOT NULL DEFAULT 0,
    PRIMARY KEY (account_id, asset)
);
