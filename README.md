# Mini Exchange

A small stock exchange backend in Java 17 and Spring Boot 3. It takes limit orders over HTTP, matches buyers with sellers, and moves cash and shares in a double-entry ledger. Its goal is to never lose an order and never process one twice.

**Results**

- **[Crash drill](docs/results/crash-drill.md):** in 490 rounds, the service, PostgreSQL or Kafka was killed, was paused or lost its data while orders were flowing. No order was lost or doubled, and no balance was wrong. The drill can also fail: a script removed six protections, one at a time, and each time the drill turned red.
- **[Load test](docs/results/load-test.md):** on one Mac mini that also ran the load generator, the database and Kafka, 800 new orders per second passed when they were spread evenly over 8 symbols, and 700 when 80% of them were for one symbol. The next higher rates, 1,000 and 800, failed. With the settings at the start, only 350 passed. 800 is close to the limit: in an earlier run, it passed in only two of four tests. The page shows what was in the way and which change helped.
- **The weak spot is a sudden peak.** With 1,500 or 3,000 orders per second for five seconds, no order was lost, but clients waited too long for their replies, and the load generator could not send all of its requests. No counted test of a peak has passed yet.
- **[Three decisions](docs/decisions.md):** why Kafka, why one transaction for a trade and its money, why one thread for each symbol, and what each choice cost.

## How it works

1. `POST /api/v1/orders` stores the order, holds the cash or shares for it, and stores a command for the engine, all in one PostgreSQL transaction. The client gets `201` only after that commit.
2. A relay sends the stored commands to Kafka. Each stock symbol belongs to one of four partitions, so its commands stay in order.
3. The matching engine fills orders by best price, then by arrival. The trades, the ledger entries and the ids of the processed commands are saved in one transaction. A command that arrives twice is counted and skipped.
4. After any error, the engine drops its order book and builds it again from the database. The failed batch comes again every second until it succeeds.
5. A sweeper sends commands again that have waited too long.
6. When Kafka shuts out a consumer, the service starts its consumers again by itself. The health check says `DOWN` until all four are back.

Every movement in the ledger adds up to zero, and the database refuses one that does not.

| Module | Content |
| --- | --- |
| `exchange-api` | Requests, replies and the Kafka message |
| `exchange-service` | The exchange itself |
| `exchange-proof` | Tools that check the exchange from the outside: audit, client journal, replay and crash drills |

## Status

All planned parts are built, each with tests:

- Place, cancel and find orders, make deposits, and read balances over HTTP
- Matching by price and arrival, partly filled orders, and a stop before an account trades with itself
- The ledger, with holds and releases
- The way from the database through Kafka to the engine, with retries, takeover by a second engine, and the sweeper
- A limit on waiting orders: when it is reached, new orders get `503`
- An audit of ten SQL queries over the whole database. The tests plant 17 errors, and the expected query finds each one.
- A client journal, which keeps every request and reply. Seven checks compare what the clients were told with what is stored.
- A replay, which gives all processed commands to a new matching engine and compares the trades and the orders with the database
- A test with 2,000 random orders over HTTP, followed by the audit, the journal checks and the replay
- A crash drill, which runs the service as its own process while eight clients send orders. It kills the service at seven exact points, for example in the middle of a trade, and at random moments. It also kills PostgreSQL and Kafka, deletes the data of Kafka, and pauses an engine that wakes up after a second one has taken over. Then the audit, the journal checks and the replay look for anything that was lost or doubled.
- Six patches that each remove one protection. The drill must then turn red, otherwise it proves nothing.
- A load test with k6, which ends each step with the audit. It has three kinds of load: spread evenly, one busy symbol, and a short burst.
- A filter that refuses requests from foreign web pages, because a page in a browser on the same computer could otherwise send orders

The tests use a real PostgreSQL and a real Kafka in containers. They force errors at many points and check what is stored afterwards.

**Limits:** there is no login, so the service listens only on `127.0.0.1`. Whoever reaches its port can also make deposits through `/internal`. Kafka has no login either, so the engine trusts the account, the price and the quantity in each message. There are no market orders and no fees. PostgreSQL and Kafka run as one server each, without a copy. Free support for Spring Boot 3.5 has ended, so a public service should move to Spring Boot 4 first. All symbols, accounts and prices are invented.

## Test

You need Java 17 and Docker.

```bash
./mvnw test      # unit tests and structure rules, no Docker needed
./mvnw verify    # also the tests with PostgreSQL and Kafka, coverage and code style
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

## How it is made

I direct the work. [Claude Code](https://claude.com/claude-code) writes the code and the tests. Each behaviour starts with a test, and the history shows the test and the code as separate commits.

Some comments and commit messages name a section, a rule or a trap, for example "section 4.3" or "trap T20". They refer to a specification that is not part of this repository.
