# Mini Exchange

A small stock exchange backend in Java 17 and Spring Boot 3. It takes limit orders over HTTP, matches buyers with sellers, and moves cash and shares in a double-entry ledger. Its goal is to never lose an order and never process one twice.

This is a work in progress. The crash drills and load tests are not finished, so there are no results for them yet.

## How it works

1. `POST /api/v1/orders` stores the order, holds the cash or shares for it, and stores a command for the engine, all in one PostgreSQL transaction. The client gets `201` only after that commit.
2. A relay sends the stored commands to Kafka. Each stock symbol belongs to one of four partitions, so its commands stay in order.
3. The matching engine fills orders by best price, then by arrival. The trades, the ledger entries and the ids of the processed commands are saved in one transaction. A command that arrives twice is counted and skipped.
4. After any error, the engine drops its order book and builds it again from the database. The failed batch comes again every second until it succeeds.
5. A sweeper sends commands again that have waited too long.

Every movement in the ledger adds up to zero, and the database refuses one that does not.

| Module | Content |
| --- | --- |
| `exchange-api` | Requests, replies and the Kafka message |
| `exchange-service` | The exchange itself |
| `exchange-proof` | Tools that check the exchange from the outside, so far the audit |

## Status

**Works today, each part with tests:**

- Place, cancel and find orders, make deposits, and read balances over HTTP
- Matching by price and arrival, partly filled orders, and a stop before an account trades with itself
- The ledger, with holds and releases
- The way from the database through Kafka to the engine, with retries, takeover by a second engine, and the sweeper
- A limit on waiting orders: when it is reached, new orders get `503`
- An audit of ten SQL queries over the whole database. The tests plant 15 errors, and the expected query finds each one.

The tests use a real PostgreSQL and a real Kafka in containers. They force errors at many points and check what is stored afterwards.

**Still in progress:**

- A client journal, which compares what clients were told with what is stored
- A full run with random orders, followed by the audit and a replay of all trades
- Crash drills that kill the service, PostgreSQL and Kafka during traffic
- Load tests

**Limits:** there is no login, so the service listens only on `127.0.0.1`. There are no market orders and no fees. PostgreSQL and Kafka run as one server each, without a copy. All symbols, accounts and prices are invented.

## Test

You need Java 17 and Docker.

```bash
./mvnw test      # unit tests and structure rules, no Docker needed
./mvnw verify    # everything: also the tests with PostgreSQL and Kafka, coverage and code style
```

## Run

Start PostgreSQL and Kafka:

```bash
docker run -d --name mini-exchange-postgres -p 127.0.0.1:15432:5432 \
  -e POSTGRES_DB=exchange -e POSTGRES_USER=exchange -e POSTGRES_PASSWORD=exchange \
  postgres:16.16

docker run -d --name mini-exchange-kafka -p 127.0.0.1:19092:19092 \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://:19092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:19092 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
  apache/kafka:3.9.2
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
docker rm -f -v mini-exchange-postgres mini-exchange-kafka
```

## How it is made

I direct the work. [Claude Code](https://claude.com/claude-code) writes the code and the tests. Each behaviour starts with a test, and the history shows the test and the code as separate commits.

Some comments and commit messages name a section, a rule or a trap, for example "section 4.3" or "trap T20". They refer to a specification that is not part of this repository.
