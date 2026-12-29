# Load test: results

**The question.** How many new orders per second can the exchange handle on one small computer, with the settings it started with?

**The answer.** 350 orders per second passed in both runs, and 400 failed in both. At 400, the replies were still fast and no order was lost. But some orders waited too long for the engine: the slowest 1% waited about 1.4 seconds or more in the first run, and about 3.4 seconds or more in the second one. The limit is 1 second.

Nothing was tuned for these runs. This page belongs to section 6.4 of [`the specification`](../../the specification). All results come from [`raw/load.csv`](raw/load.csv) and the files in [`raw/load-test`](raw/load-test).

## What was measured

A client sends an order. The exchange stores it and replies. Orders and cancels then go through Kafka, a system that passes on messages, to an engine. The engine matches the order with other orders. The reply does not wait for that. So there are two times:

- **Reply:** from the request of the client to the answer.
- **Wait:** from the moment when the service starts to store the order to the moment when the engine has matched it and starts to write the result. The time to write that result is not part of the wait.

The times are given as p50, p95 and p99. A p99 of 20 ms means that 99% were done within 20 ms.

One step tests one rate, for example 200 new orders per second:

1. Start with an empty database, an empty Kafka and a new service. Give 2,000 accounts cash and shares.
2. **Warm-up:** send 200 orders per second for 30 seconds, and wait until all are processed. A new Java process is slow at first, and this should not decide the result.
3. **Measure:** send orders at the rate of the step for 60 seconds. They are spread evenly over 8 symbols. One request in ten is a cancel and comes on top of the rate.
4. Wait until all orders are processed. Then the **audit** checks the whole database with ten queries. For example, all money and all shares must add up.

The load is **open**: the load generator k6 sends each request on time, also when earlier replies are late. So a slow service cannot slow down the test and hide.

A step passes when all five conditions are true:

| Condition | Limit |
| --- | --- |
| Reply, p99 | at most 200 ms |
| Failed requests | less than 0.1% |
| Requests that k6 could not send, because too many replies were missing | 0 |
| Wait, p99 | at most 1,000 ms |
| Audit | finds nothing |

The rate was doubled from 100 until a step failed. Then came three rates between the last good one and the failed one. The second run played the same rates in the same order. The **break point** is the lowest rate that fails. The **published speed** is the highest rate that passes below it.

## Where and when

The load generator, the service, PostgreSQL and Kafka all shared one small computer.

| What | Value |
| --- | --- |
| Date | 2026-12-29, from 05:42 to 06:11 UTC, both runs directly after each other |
| Commit | `62a1dcc170d1eb0d0f888ba6e4055aa1eb942349` for all steps |
| Computer | Mac mini, Apple M1, 8 cores, 8 GB memory, macOS 26.6.2 |
| Directly on the Mac | The service on OpenJDK 17.0.21.1 with at most 512 MB for its objects, and k6 2.4.0 |
| In a virtual machine with 4 CPUs and 3 GB memory | PostgreSQL 16.16 and Kafka 3.9.2 with one broker, in Docker 29.5.2 |
| PostgreSQL | `fsync` and `synchronous_commit` on, so each commit waits for the disk of the virtual machine. It does not wait until the data is on the SSD of the Mac for good. 512 MB memory. |
| Engine | 4 threads, 2 symbols for each. One order or cancel in each transaction (`batch-size: 1`). |
| Way to the engine | A timer sends new orders and cancels to Kafka 10 ms after its last turn, at most 500 at a time. |
| Connections to the database | at most 20 |

All settings are those of section 5.4 of `the specification`, without a change. The full list is in [`machine-and-settings.txt`](raw/load-test/machine-and-settings.txt).

## Results

All times are in milliseconds, rounded to whole numbers. The rows are sorted by rate. They were played in the order 100, 200, 400, 250, 300, 350.

**Run 1**

| Orders per second | Reply p99 | Failed requests | Not sent by k6 | Wait p50 | Wait p95 | Wait p99 | Orders waiting at the end | Audit | Result | Broken condition |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 100 | 7 | 0% | 0 | 13 | 21 | 22 | 1 | clean | pass | |
| 200 | 9 | 0% | 0 | 14 | 20 | 27 | 2 | clean | pass | |
| 250 | 11 | 0% | 0 | 15 | 23 | 35 | 2 | clean | pass | |
| 300 | 15 | 0% | 0 | 17 | 37 | 158 | 6 | clean | pass | |
| 350 | 17 | 0% | 0 | 23 | 91 | 192 | 6 | clean | pass | |
| 400 | 22 | 0% | 0 | 78 | 898 | 1,377 | 9 | clean | **fail** | wait p99 |

**Run 2**

| Orders per second | Reply p99 | Failed requests | Not sent by k6 | Wait p50 | Wait p95 | Wait p99 | Orders waiting at the end | Audit | Result | Broken condition |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 100 | 9 | 0% | 0 | 13 | 21 | 24 | 2 | clean | pass | |
| 200 | 13 | 0% | 0 | 15 | 22 | 47 | 2 | clean | pass | |
| 250 | 11 | 0% | 0 | 15 | 24 | 38 | 3 | clean | pass | |
| 300 | 14 | 0% | 0 | 17 | 35 | 78 | 3 | clean | pass | |
| 350 | 17 | 0% | 0 | 23 | 244 | 490 | 9 | clean | pass | |
| 400 | 24 | 0% | 0 | 236 | 2,938 | 3,424 | 13 | clean | **fail** | wait p99 |

“Orders waiting at the end” counts the orders that were stored but not yet matched when k6 sent its last request.

| | Run 1 | Run 2 |
| --- | --- | --- |
| Break point | 400 | 400 |
| Published speed | 350 | 350 |

Both runs have the same break point, so no third run was needed. All 12 steps that were started are in the tables. None was repeated, and none was left out. Together, the measured minutes had 192,007 orders, and no request failed.

## How slow a new start is

The warm-up is the same in each step: 200 orders per second for 30 seconds, on a service that has just started. Its waits do not count for the result, but they show how slow the exchange is just after a start, when the Java process, PostgreSQL and Kafka are all new. There were 12 warm-ups:

| Wait in the warm-up | Lowest of 12 | Median of 12 | Highest of 12 |
| --- | --- | --- | --- |
| p50 | 16 | 16 | 17 |
| p95 | 46 | 112 | 267 |
| p99 | 218 | 275 | 480 |

After the warm-up, the same 200 orders per second had a wait p99 of 27 and 47 ms. So most orders are fast also after a new start, but the slowest ones wait much longer.

The very first moment of the service is not in these numbers. Before the warm-up, it had already stored the 18,000 deposits that give the accounts their cash and shares. The numbers are also not the full cost of a restart in real use: here there were no orders yet, and a real restart also builds the order books again from the open orders.

## What the numbers do not show

- **The speed of a server.** Everything shared one small computer, and k6 took a part of it. PostgreSQL ran in a virtual machine, and a commit there does not wait until the data is on the SSD of the Mac for good. That takes less time than waiting for this SSD would take. How a server compares was not measured.
- **The exact limit.** It is somewhere between 350 and 400. No rate between them was played.
- **Why 400 fails.** The steps measured how long orders waited, not where. When the last request was sent, only 9 and 13 orders were waiting. So almost all of the long waits came earlier in the minute, but the files do not say when.
- **How much a result can change.** There are only two runs, both within the same half hour. Near the limit they differ a lot: the wait p99 at 400 was 1,377 and 3,424 ms, and at 350 it was 192 and 490 ms.
- **A long time.** Each rate was measured for one minute, not for hours.
- **Other kinds of load.** The orders were spread evenly over the symbols, at a constant rate.
- **A computer without other work.** Other projects use the same Mac. A step started only when the load of the last minute, as macOS counts it, was below 5. The highest value at a start was 4.90.

## How to repeat it

You need the tools of `the plan`, section 1, a running Docker, and the free ports 8080, 15432 and 19092. A step takes about two minutes.

`run.sh` always plays the last commit. After a later change, the same command measures another service. To measure the service of this page, make a clone of the repository and check out the commit of this page there, see [Where and when](#where-and-when).

The script also adds a line to `raw/load.csv`. In a clone, nobody can take this line for a result of this page.

```bash
./load/run.sh spread 400

# similar orders as in this step of run 1, with the seed from its file
SEED=1798523228 ./load/run.sh spread 400
```

The **seed** is the number from which k6 makes its random orders. Two steps with the same seed are similar, but not the same: a few orders, and which orders are cancelled, depend on how fast the replies come.

`raw/load-test` has one file for each step, for example [`run-1-03-spread-400.txt`](raw/load-test/run-1-03-spread-400.txt) for the third step of run 1. It has the seed, all numbers of the step, and the load of the Mac before and after it.
