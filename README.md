# Mini Exchange

[![verify](https://github.com/tommyonew/mini-exchange/actions/workflows/verify.yml/badge.svg)](https://github.com/tommyonew/mini-exchange/actions/workflows/verify.yml)

A small stock exchange backend in Java 17 and Spring Boot 3. It takes limit orders over HTTP, matches buyers with sellers, and moves cash and shares in a double-entry ledger. Its goal is to never lose an order and never process one twice.

## Results

- **[Crash drill](docs/results/crash-drill.md):** in 490 rounds, the service, PostgreSQL or Kafka was killed, was paused or lost its data while orders were flowing. No order was lost or doubled, and no balance was wrong. The drill can also fail: a script removed six protections, one at a time, and each time the drill turned red.
- **[Load test](docs/results/load-test.md):** on one Mac mini that also ran the load generator, the database and Kafka, 800 new orders per second passed when they were spread evenly over 8 symbols, and 700 when 80% of them were for one symbol. The next higher rates, 1,000 and 800, failed. With the settings at the start, only 350 passed. 800 is close to the limit: in an earlier run, it passed in only two of four tests. The page shows what was in the way and which change helped.
- **The weak spot is a sudden peak.** With 1,500 or 3,000 orders per second for five seconds, no order was lost, but clients waited too long for their replies, and the load generator could not send all of its requests. No counted test of a peak has passed yet.
- **[Three decisions](docs/decisions.md):** why Kafka, why one transaction for a trade and its money, why one thread for each symbol, and what each choice cost.

## How it works

```mermaid
flowchart TB
    client([Client]) -->|"POST /orders"| intake[Intake]
    intake -->|"201 after the commit"| client
    intake -->|"1. order, hold and command<br/>in one transaction"| db[(PostgreSQL)]
    sweeper[Sweeper] -.->|"5. marks lost<br/>commands as unsent"| db
    db -->|"2. unsent commands"| relay[Relay]
    relay --> kafka[["Kafka<br/>4 partitions"]]
    kafka --> engine["Matching engine<br/>one thread for each partition"]
    engine -->|"3. trades, ledger and<br/>processed ids in one transaction"| db
```

1. `POST /api/v1/orders` stores the order, holds the cash or shares for it, and stores a command for the engine, all in one PostgreSQL transaction. The client gets `201` only after that commit.
2. A relay sends the stored commands to Kafka. Each stock symbol belongs to one of four partitions, so its commands stay in order.
3. The matching engine fills orders by best price, then by arrival. The trades, the ledger entries and the ids of the processed commands are saved in one transaction. A command that arrives twice is counted and skipped.
4. After any error, the engine drops its order book and builds it again from the database. The failed batch comes again every second until it succeeds.
5. A sweeper sends commands again that have waited too long.
6. When Kafka shuts out a consumer, the service starts its consumers again by itself. The health check says `DOWN` until all four are back.

Every movement in the ledger adds up to zero, and the database refuses one that does not. When two engines have the same partition after a pause, the older one is refused.

**Built with** Java 17, Spring Boot 3.5, PostgreSQL 16 with Flyway, Kafka 3.9, JUnit 5, Testcontainers, ArchUnit, PIT and k6. The code has ports and adapters: `domain` knows nothing about Spring, the database or the clock.

| Module | Content |
| --- | --- |
| [`exchange-api`](exchange-api) | Requests, replies and the Kafka message |
| [`exchange-service`](exchange-service) | The exchange itself |
| [`exchange-proof`](exchange-proof) | Tools that check the exchange from the outside: audit, client journal, replay and crash drills |

**Good places to start reading:** [`MatchingEngine`](exchange-service/src/main/java/dev/miniexchange/domain/matching/MatchingEngine.java), [`SettleBatchService`](exchange-service/src/main/java/dev/miniexchange/application/service/SettleBatchService.java), [`LedgerJdbcRepository`](exchange-service/src/main/java/dev/miniexchange/adapter/out/persistence/LedgerJdbcRepository.java) and the [database schema](exchange-service/src/main/resources/db/migration/V1__init.sql).

## FAQ

**How is an order never lost?**
The client gets `201` only after PostgreSQL has committed the order, the hold and a command for the engine, all in one transaction. When Kafka is down or loses its data, the command is still in the database and is sent again.

**How is an order never processed twice?**
A command may arrive twice, but the second one has no effect. The `clientOrderId` is unique for each account, so a repeated request returns the same order. The engine saves the id of each processed command in the same transaction as the trades and the money, so it skips a repeat.

**What happens when the service dies in the middle of a trade?**
The trade, its money and the processed ids are all saved, or none of them are. After the restart, the engine builds its order book again from the database. Kafka delivers again what was not confirmed.

**What if an old engine wakes up after a new one has taken over?**
Each takeover raises a number in the database, the epoch. Every batch first checks that number, so the old engine is refused and its batch stores nothing.

**Why not send an order straight to Kafka?**
PostgreSQL could save the order while Kafka fails, or the other way round. Storing the command together with the order (a transactional outbox) avoids that.

**Why Kafka, and not a table in the database as the queue?**
Kafka keeps the commands of a partition in order, delivers them until the engine confirms, and hands a partition over when a service stops. With a table, all three would have to be written by hand. The price is a second server that can fail: when Kafka was off for 10 seconds, the engine stood still for 22 to 24 seconds. New orders were still accepted.

**Why are a trade and its money saved in one transaction?**
After a crash, both are there or both are missing, so nothing has to be repaired. The price is five more SQL statements in each transaction. At 400 orders per second, with one command in each transaction, they took 24% to 32% of the engine's time in transactions.

**Why does only one thread match a symbol?**
It keeps the open orders in memory and finds the best one without locks and without a trip to the database. The price is a limit for a busy symbol, because the other threads cannot help. In the load test, such a thread settled about 630 commands per second.

**Is this exactly-once delivery?**
No. Commands are delivered at least once, but each one takes effect only once.

**How do you know that it works?**
The [crash drill](docs/results/crash-drill.md) ran 490 rounds, and no order was lost or doubled. Six protections were removed, one at a time, and each time the drill turned red.

**What moved the limit from 350 to 800 orders per second?**
One change. The engine used to settle one command at a time, with 6 to 12 trips to the database for each. Now it settles up to 20 in one transaction, and they share the trips. The result fits this explanation but does not prove it. The [load test](docs/results/load-test.md#why-400-fails) has the measurements, and the predictions that were wrong.

**What does this design cost?**
Some waiting time, a second server that can fail, and a limit for one busy symbol. The [three decisions](docs/decisions.md) give the numbers.

## API

| Request | Success | Meaning |
| --- | --- | --- |
| `POST /api/v1/orders` | `201`, or `200` for a repeat | Place a limit order. The same `clientOrderId` never makes a second order. |
| `POST /api/v1/orders/{orderId}/cancel` | `202`, or `200` when it is cancelled already | Ask for a cancel. The engine decides. |
| `GET /api/v1/orders/{orderId}` | `200` | Read an order |
| `GET /api/v1/orders?accountId=7&clientOrderId=b-1` | `200` | Find an order by the id of the client |
| `GET /api/v1/accounts/{accountId}/balances` | `200` | Read the balances |
| `POST /internal/api/v1/deposits` | `201`, or `200` for a repeat | Bring cash or shares into the exchange |

After a `4xx` or a `503`, nothing of the request is stored. After a `500` or no reply, the client sends the same request again, and the next reply tells the truth. When 20,000 orders wait for the engine, new ones get `503`.

## How it is tested

- **More than 1,800 unit and integration tests.** The integration tests use a real PostgreSQL and a real Kafka in containers. They force errors at many points and check what is stored afterwards.
- **Quality gates.** The build fails when less than 80% of the lines or branches of the service are covered, when a layer uses one that it must not use, or when any class but one writes the ledger. Mutation tests plant errors in the domain code, and their build fails when the tests notice less than 80% of them.
- **An audit** of ten SQL queries over the whole database. The tests plant 17 errors, and the expected query finds each one.
- **A client journal,** which keeps every request and reply. Seven checks compare what the clients were told with what is stored.
- **A replay,** which gives all processed commands to a new matching engine and compares the trades and the orders with the database.
- **A crash drill,** which runs the service as its own process while eight clients send orders. It kills the service at seven exact points, for example in the middle of a trade, and at random moments. It also kills PostgreSQL and Kafka, deletes the data of Kafka, and pauses an engine that wakes up after a second one has taken over. Then the audit, the journal checks and the replay look for anything that was lost or doubled.
- **A load test** with k6, which ends each step with the audit.

You need Java 17 and Docker.

```bash
./mvnw test      # unit tests and structure rules, no Docker needed
./mvnw verify    # also the tests with PostgreSQL and Kafka, coverage and code style
./mvnw verify -Pmutation # also the mutation tests
./mvnw verify -Pdrill    # also the crash drill in its short mode, takes about 15 minutes
```

The result pages say how to repeat the full crash drill, the six patches and the load test.

The crash drill needs the ports 8080, 8081, 15432 and 19092. It uses the containers of `compose.yaml` and **deletes all data in them**.

## Run

Start PostgreSQL and Kafka:

```bash
docker compose up -d --wait
```

The password is only for this local database. Build and start the service:

```bash
./mvnw -pl exchange-service -am package -DskipTests
java -jar exchange-service/target/exchange-service-1.0.0-SNAPSHOT-exec.jar
```

In a second terminal, give one account cash and another one shares, then let them trade:

```bash
post() { curl -s -H 'Content-Type: application/json' -d "$2" "http://127.0.0.1:8080$1"; echo; }

post /internal/api/v1/deposits '{"depositId":"d-1","accountId":7,"asset":"IDR","amount":1000000}'
post /internal/api/v1/deposits '{"depositId":"d-2","accountId":8,"asset":"ALFA","amount":100}'

post /api/v1/orders '{"accountId":8,"clientOrderId":"s-1","symbol":"ALFA","side":"SELL","limitPrice":9000,"quantity":100}'
post /api/v1/orders '{"accountId":7,"clientOrderId":"b-1","symbol":"ALFA","side":"BUY","limitPrice":9100,"quantity":100}'

curl -s 'http://127.0.0.1:8080/api/v1/orders?accountId=7&clientOrderId=b-1'; echo
curl -s http://127.0.0.1:8080/api/v1/accounts/7/balances; echo
```

Right after a start, the engine needs a few seconds to join Kafka, and the orders wait as `ACCEPTED`. Repeat the last two lines until the buy order is `FILLED`. It trades at 9,000, the price of the order that came first, so the buyer has 100 shares and 100,000 rupiah.

Always delete the data of PostgreSQL and Kafka together:

```bash
docker compose down --volumes
```

## Limits

- There is no login, so the service listens only on `127.0.0.1`, and a filter refuses requests from foreign web pages. Whoever reaches its port can also make deposits through `/internal`.
- Kafka has no login either, so the engine trusts the account, the price and the quantity in each message.
- There are no market orders and no fees. An account cannot trade with itself: the open rest of its newer order is cancelled.
- PostgreSQL and Kafka run as one server each, without a copy.
- Free support for Spring Boot 3.5 has ended, so a public service should move to Spring Boot 4 first.
- All symbols, accounts and prices are invented.

## How it is made

I direct the work. [Claude Code](https://claude.com/claude-code) writes the code and the tests. Each behaviour starts with a test, and the history shows the test and the code as separate commits. Some commit messages name a slice, a section or a trap, such as `S06` or "section 4.3". These are parts of my working documents, which are not in this repository.

## License

[MIT](LICENSE)
