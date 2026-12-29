# Load test: results

**The question.** How many new orders per second can the exchange handle on one small computer?

**The answer.** 800 orders per second, when they are spread evenly over 8 symbols. This is the published speed, the highest rate that passed. But 800 is the edge: it passed in only two of its four runs. Other programs disturbed one of the two runs that failed. Of the three runs that count, the middle one passed. 1,000 failed in all four runs.

With the settings it started with, the exchange was slower: 350 passed in both runs, and 400 failed in both. The replies were still fast at 400, but some orders waited too long for the engine. One change moved the limit: the engine now settles up to 20 commands in one transaction. Before, it was one.

| | Settings at the start | After the change |
| --- | --- | --- |
| Break point: the lowest rate that fails | 400 | 1,000 |
| Published speed: the highest rate that passes below it | 350 | 800, but only 2 of its 4 runs passed |
| 99% of the orders waited at most, at 400, middle of three runs | 2,686 ms | 44 ms |

The audit was clean after every step on this page, also after those that failed.

This page belongs to section 6.4 of [`the specification`](../../the specification). All results come from [`raw/load.csv`](raw/load.csv) and the files in [`raw/load-test`](raw/load-test).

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

The rate was doubled from 100 until a step failed. Then came three rates between the last good one and the failed one.

## Where and when

The load generator, the service, PostgreSQL and Kafka all shared one small computer.

| What | Value |
| --- | --- |
| Computer | Mac mini, Apple M1, 8 cores, 8 GB memory, macOS 26.6.2 |
| Directly on the Mac | The service on OpenJDK 17.0.21.1 with at most 512 MB for its objects, and k6 2.4.0 |
| In a virtual machine with 4 CPUs and 3 GB memory | PostgreSQL 16.16 and Kafka 3.9.2 with one broker, in Docker 29.5.2 |
| PostgreSQL | `fsync` and `synchronous_commit` on, so each commit waits for the disk of the virtual machine. It does not wait until the data is on the SSD of the Mac for good. 512 MB memory. |
| Engine | 4 threads, 2 symbols for each |
| Way to the engine | A timer sends new orders and cancels to Kafka 10 ms after its last turn, at most 500 at a time. |
| Connections to the database | at most 20 |

All settings are those of section 5.4 of `the specification`. Only `batch-size`, the most commands in one transaction, was changed. The full list is in [`machine-and-settings.txt`](raw/load-test/machine-and-settings.txt).

All steps were played on 2026-12-29. In `load.csv`, the commit says which part of this page a step belongs to:

| Part | Steps | Time in UTC | `batch-size` | Commit |
| --- | --- | --- | --- | --- |
| [The first two runs](#the-first-two-runs) | 12 | 05:42 to 06:11 | 1 | `62a1dcc170d1eb0d0f888ba6e4055aa1eb942349` |
| [Why 400 fails](#why-400-fails) | 5 | later that day | 1 | `be51846c1e95ae8c5cf614f39249c5c9bbc01ab7` |
| [After the change](#after-the-change), before | 38 together | 11:48 to 14:22 | 1 | `5ecd7dcb7cf9311136706c41bcc92962b6f399c7` |
| [After the change](#after-the-change), after | | | 20 | `27f3321113fe9cb872a8d6d83d4b0120906e1cf9` |

**Libraries.** All these steps used the PostgreSQL driver 42.7.11 and Tomcat 10.1.55. Later, both got newer versions because of security reports, 42.7.15 and 10.1.63. The newer driver sends `BEGIN`, the start of a transaction, together with the first statement. So numbers from before and after it are not strictly comparable.

**A shared Mac.** Other projects use the same computer. A step started only when the load of the last minute, as macOS counts it, was below 5. For the 38 steps around the change, there were two more rules:

- A step started only when all programs outside of the test together used less than one CPU.
- When they used more than one CPU on average in the 60 measured seconds, the step was called **disturbed**. It is shown, but it does not count. It was played again, and so was the other step of its pair. A script decided this from the CPU alone, before anybody had seen the result. The limit was in the script before the first step.

Three trial steps at 100 had tested the recorder and the scripts before, in a clone of the repository. Their lines are not in `load.csv`. No other step is left out on this page, and none was repeated because of its result.

## The first two runs

Nothing was tuned. The second run played the same rates in the same order as the first one: 100, 200, 400, 250, 300, 350. All times on this page are in milliseconds.

**Run 1**

| Orders per second | Reply p99 | Wait p50 | Wait p95 | Wait p99 | Orders waiting at the end | Result |
| --- | --- | --- | --- | --- | --- | --- |
| 100 | 7 | 13 | 21 | 22 | 1 | pass |
| 200 | 9 | 14 | 20 | 27 | 2 | pass |
| 250 | 11 | 15 | 23 | 35 | 2 | pass |
| 300 | 15 | 17 | 37 | 158 | 6 | pass |
| 350 | 17 | 23 | 91 | 192 | 6 | pass |
| 400 | 22 | 78 | 898 | 1,377 | 9 | **fail** |

**Run 2**

| Orders per second | Reply p99 | Wait p50 | Wait p95 | Wait p99 | Orders waiting at the end | Result |
| --- | --- | --- | --- | --- | --- | --- |
| 100 | 9 | 13 | 21 | 24 | 2 | pass |
| 200 | 13 | 15 | 22 | 47 | 2 | pass |
| 250 | 11 | 15 | 24 | 38 | 3 | pass |
| 300 | 14 | 17 | 35 | 78 | 3 | pass |
| 350 | 17 | 23 | 244 | 490 | 9 | pass |
| 400 | 24 | 236 | 2,938 | 3,424 | 13 | **fail** |

At 400, only the wait p99 was over its limit. In all 12 steps, no request failed and k6 sent every request. “Orders waiting at the end” counts the orders that were stored but not yet matched when k6 sent its last request.

**How slow a new start is.** The warm-up is the same in each step: 200 orders per second on a service that has just started. Its waits do not count for the result. In the 12 warm-ups, the wait p99 was between 218 and 480 ms, and the median was 275. After the warm-up, it was 27 and 47 ms at the same rate. So most orders are fast also after a new start, but the slowest ones wait much longer. The very first moment is not in these numbers, because the service had already stored 18,000 deposits. A real restart also builds the order books again from the open orders, and here there were none.

## Why 400 fails

**The bottleneck.** Each of the four engine threads settles one command at a time, and makes 6 to 12 trips to the database for it, one after the other. So at 400 orders per second a thread has almost no time left. Then anything that costs it a little more time decides whether a step fails.

- A **command** is an order or a cancel. To **settle** it means to match it and to store the result.
- A **trip** is one question to PostgreSQL and the way back of the answer.
- A **partition** is a fixed quarter of the symbols. Each engine thread works for one partition, so it cannot help another thread.

Five more steps were played to find this, with a recorder that read the database, the service and the computer up to ten times a second:

| Step | Orders per second | Wait p50 | Wait p99 | Orders waiting at the end | Result |
| --- | --- | --- | --- | --- | --- |
| 1 | 350 | 23 | 380 | 6 | pass |
| 2 | 400 | 64 | 968 | 16 | pass |
| 3 | 200 | 15 | 32 | 1 | pass |
| 4 | 400 | 111 | 2,721 | 9 | **fail** |
| 5 | 400 | 1,077 | 3,515 | 181 | **fail** |

Steps 1 to 4 were planned. Step 5 came later, to measure single trips. One step at 400 passed, but it was only 32 ms below the limit.

The long waits start in the first seconds, not at the end. In the first ten seconds of steps 2, 4 and 5, 414, 417 and 418 commands came each second, but the four threads together had room for only 404, 398 and 383. Later they had a little more room than needed, so a long queue took tens of seconds to go away.

A thread cannot help another one. So one partition can have a long queue while the others have none:

| | Step 2 | Step 4 | Step 5 |
| --- | --- | --- | --- |
| Wait p99 of the four partitions | 515, 325, 499, **1,001** | 428, 650, **2,765**, 705 | 2,952, 1,515, 2,056, 3,564 |
| Orders that waited more than 900 ms | 616, all in one partition | 3,474, all in one partition | 14,048, in all four |
| The likely reason | More commands: 113 a second in the first ten seconds, the others had 98 to 102 | Slow reads: they cost 1.1 ms for each command in the first ten seconds and 1.8 ms in the next ten, in the others at most 0.1 ms | Slow reads: up to 2.0 ms for each command, at some time in every partition |

The slow reads are explained [below](#a-second-cause-slow-reads).

### Evidence 1: the time follows the number of trips

This comes from the log of the service: the time from one commit to the next, when the next command was already waiting.

| Command | Trips | Step 2 | Step 4 | Step 5 |
| --- | --- | --- | --- | --- |
| Order without a trade | 6 | 6.7 ms | 6.8 ms | 7.0 ms |
| Cancel of an order that is already done | 6 | 6.7 ms | 6.3 ms | 6.3 ms |
| Cancel that takes an order back | 11 | 11.0 ms | 11.1 ms | 11.2 ms |
| Order with trades | 12 | 12.2 ms | 12.3 ms | 12.5 ms |

Twice as many trips take 1.8 times as long. What is inside the trips hardly matters: in step 5, an order with 1 trade took 12.4 ms, and an order with 4 trades 13.0 ms.

Most of a trip is the way between the Mac and the virtual machine: an empty trip took 0.95 ms from the Mac, and 0.21 ms inside the virtual machine. A trip also gets slower when the load grows, from 0.57 ms at 200 orders per second to between 0.93 and 1.04 ms at 400. The CPUs were not full then, but the programs in the virtual machine had to wait for one more often. This is the likely reason.

### Evidence 2: PostgreSQL waits for the engine

This comes from the other side: the list of sessions that PostgreSQL keeps, read ten times a second. It shows what PostgreSQL did while a transaction of the engine was open.

| PostgreSQL | Step 2 | Step 4 | Step 5 |
| --- | --- | --- | --- |
| waited: its answer or the next question was on the way | 85.2% | 83.4% | 83.9% |
| worked on a question | 9.2% | 11.2% | 12.5% |
| wrote the commit | 5.6% | 5.4% | 3.6% |

If PostgreSQL or its disk were too slow, most of the time would be in the second or third row. The engine was not busy either: a thread used 4.8% to 5.7% of one CPU. So both sides wait, and the time is lost on the way between them.

### A second cause: slow reads

To change one order, the engine sometimes read the whole table of orders. In seconds 20 to 30 of step 5, that was 6,578 rows for each command on average. PostgreSQL chose this way when the table was almost empty. It seems that each connection keeps such a choice until PostgreSQL has counted the table again.

These reads can decide whether a step passes. A calculation takes their time out of the recorded steps. Step 4 then has a wait p99 of 631 to 664 ms and passes. Step 5 has 1,169 to 1,431 ms and still fails, but maybe only just. This is not exact: if each read cost 20% less or more, step 4 would have 631 to 1,053 ms, so it could also stay just over the limit.

The slow reads are not the only cause: step 2 had almost none of them in its first 20 seconds, and still came close to the limit.

### Other suspects

Connections, locks, the disk, garbage collection and checkpoints were looked at too, and none of them explains waits of seconds, see [`other-suspects.csv`](raw/load-test/bottleneck/other-suspects.csv). Not enough CPU is not ruled out as a part of the problem. The slow start is a part of it: in every step at 350 and 400, the first ten seconds had the least room.

The files are in [`raw/load-test/bottleneck`](raw/load-test/bottleneck), and each one says how it was made.

## The prediction

This was written before the change was made. **One change:** raise `exchange.engine.batch-size` from 1 to 20. Then a thread takes all commands of its partition that the Kafka client has already fetched, up to 20, and settles them together. They share the same trips, so a queue makes the engine faster for each command.

A wait p99 above 200 ms at 400 would have meant that the explanation above is wrong. This is what was expected, and what was measured:

| | Before | Expected | After | |
| --- | --- | --- | --- | --- |
| Wait p99 at 400, middle of three | 2,686 ms | below 100 ms | 44 ms | right |
| Commands in one transaction at 400 | 1.00 | about 2 | 1.89 to 2.01 | right |
| Break point | 400 | between 600 and 800 | 1,000 | **wrong**, it is higher |
| CPUs of the virtual machine | 2.5 to 2.6 of 4 at 400 | all 4 busy at a little over 600 | 3.3 to 3.4 of 4 at 800 | **wrong**, they last longer |
| The next limit | | the CPUs of the virtual machine | all connections to the database are in use, and the CPUs are nearly busy too | open, the recordings cannot separate them |

The change works against the trips and also against the slow reads. So the good result fits the explanation, but it does not prove it.

## After the change

Before and after were played directly after each other, three times at 400 and three times at 350. So a slow hour of the Mac hits both. The recorder ran in all 38 steps. In the service, only `batch-size` was different. This was the first change that was tried, so there is none that did not help.

| Orders per second | Steps | Before: wait p50 | Wait p99 | Reply p99 | Result | After: wait p50 | Wait p99 | Reply p99 | Result |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 400 | 7 and 8 | 297 | 2,823 | 31 | **fail** | 15 | 43 | 20 | pass |
| 400 | 15 and 16 | 110 | **2,686** | 24 | **fail** | 16 | 48 | 23 | pass |
| 400 | 23 and 24 | 59 | 1,251 | 24 | **fail** | 15 | **44** | 19 | pass |
| 350 | 11 and 12 | 21 | 132 | 15 | pass | 14 | 34 | 16 | pass |
| 350 | 17 and 18 | 23 | 439 | 21 | pass | 17 | 260 | 84 | pass |
| 350 | 25 and 26 | 22 | **239** | 18 | pass | 15 | **97** | 34 | pass |

The middle wait p99 of each three is bold. These pairs do not count, because one of their steps was disturbed:

| Orders per second | Steps | CPUs of other programs, before and after | Before: wait p99 | Result | After: wait p99 | Result |
| --- | --- | --- | --- | --- | --- | --- |
| 400 | 1 and 2 | **2.91** and 0.32 | 45,415 | **fail** | 89 | pass |
| 400 | 3 and 4 | 0.47 and **1.11** | 7,743 | **fail** | 90 | pass |
| 400 | 5 and 6 | **1.08** and 0.46 | 1,794 | **fail** | 61 | pass |
| 350 | 9 and 10 | 0.19 and **1.04** | 278 | pass | 36 | pass |
| 400 | 13 and 14 | **1.66** and 0.24 | 24,217 | **fail** | 47 | pass |
| 400 | 19 and 20 | **1.03** and 0.28 | 3,137 | **fail** | 55 | pass |
| 400 | 21 and 22 | **1.11** and 0.85 | 8,481 | **fail** | 56 | pass |

They show the same: at 400, all nine steps before the change failed, and all nine after it passed.

A transaction takes about as long as before, 8.2 to 8.9 ms instead of 7.5 to 8.1, but at 400 it settles two commands. So an engine thread has work in 45% of the time, and no longer in 78% to 82%.

### The new break point

These steps have batch size 20. The rate was doubled until a step failed. Then came three rates in between, and then the last good rate and the break rate until each had three results that count.

| Step | Orders per second | CPUs of other programs | Wait p99 | Reply p99 | Failed requests | Not sent by k6 | Orders waiting at the end | Result |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 27 | 800 | 0.36 | 587 | 150 | 0% | 0 | 76 | pass |
| 28 | 1,600 | **1.10**, does not count | 39,976 | 2,098 | 34.1% | 34,457 | 20,141 | **fail** |
| 29 | 1,600 | 0.58 | 40,210 | 1,866 | 37.4% | 28,283 | 20,503 | **fail** |
| 30 | 1,000 | 0.87 | 31,252 | 1,128 | 17.1% | 86 | 19,821 | **fail** |
| 31 | 1,200 | 0.81 | 31,511 | 2,167 | 25.2% | 10,150 | 20,211 | **fail** |
| 32 | 1,400 | 0.59 | 35,426 | 1,657 | 34.3% | 11,975 | 18,310 | **fail** |
| 33 | 800 | **1.91**, does not count | 35,858 | 3,920 | 0.05% | 9,442 | 16,520 | **fail** |
| 34 | 800 | 0.60 | 3,295 | 298 | 0% | 0 | 299 | **fail** |
| 35 | 1,000 | 0.43 | 26,084 | 623 | 11.1% | 0 | 18,016 | **fail** |
| 36 | 800 | 0.45 | 695 | 179 | 0% | 0 | 41 | pass |
| 37 | 1,000 | **1.40**, does not count | 36,849 | 1,565 | 25.4% | 3,929 | 20,184 | **fail** |
| 38 | 1,000 | 0.94 | 26,067 | 554 | 11.0% | 0 | 19,427 | **fail** |

At 800, the middle one of the three steps that count has a wait p99 of 695 ms: a pass. At 1,000, it is 26,084 ms: a fail.

**800 is the edge.** With every step counted, the first three runs at 800 are a pass and two fails. Then 800 would be the break point, and the published speed would be 400, because nothing between 400 and 800 was played. Section 6.4 of `the specification` keeps a change only if the break point moves by more than 10%. It moves from 400 to 1,000, or to 800 when every step counts. So the change stays in both cases.

All failed requests at 1,000 and above got the reply `503`. The service refuses new orders when 20,000 commands wait. This is what it should do when too much comes. In the disturbed steps 1 and 33, 22 and 20 requests got the reply `500 INTERNAL_ERROR`, because no connection to the database was free for 3 seconds. In both, an engine thread got none either. Its partition went on by itself after 2 and 3 seconds, and the audit was clean.

### Why 1,000 fails

**Most likely, the connections are used up.** The service has at most 20 connections to PostgreSQL, and the requests and the engine share them. The six counted steps show it:

| | Steps at 800 | Steps at 1,000 |
| --- | --- | --- |
| Threads that waited for a free connection, on average | 10 to 34 | 146 to 170 |
| Time until a thread got a connection, on average | 8 to 28 ms | 114 to 126 ms |
| Time of one transaction of the engine, with the wait for a connection | 29 to 43 ms | 118 to 144 ms |
| Commands in one transaction | 6.5 to 9.4 | 19.7 to 19.8 |
| Commands settled in a second, on average | 822 to 830 | 527 to 639 |

At 1,000, an engine thread waits for a connection most of the time, because the requests hold nearly all of them. So the exchange settles **fewer** commands than at 800, although more come. The batches are full at 20, so a larger batch alone is no sure help. Step 34, the one at 800 that failed, failed in the same way, but only for a short time.

The CPUs can be a part of it, because busy CPUs make every transaction longer. The virtual machine used 3.2 to 3.4 of its 4 CPUs at both rates. What was used up first was not measured.

### What the change cost

- **Replies.** At 400, the reply p99 went down. At 350, it was higher after the change in all three pairs: 16, 84 and 34 ms instead of 15, 21 and 18. Other programs are the likely reason for most of it, but not for all. These six steps cannot prove that the change costs nothing at 350. The seconds are in [`requests-at-350.csv`](raw/load-test/batch-20/requests-at-350.csv).
- **Errors reach further.** An error takes back up to 20 commands instead of one. Then all of them are settled again.
- **Crashes.** A crash can now hit a whole batch. The full crash drill was played again with batches of 20: 210 rounds, and all of them were green, see the [page of the crash drill](crash-drill.md#played-again-with-batches-of-20-and-newer-libraries).

The files are in [`raw/load-test/batch-20`](raw/load-test/batch-20). [`steps.csv`](raw/load-test/batch-20/steps.csv) has all 38 steps, and each file says how it was made.

## What is not known

- **Other kinds of load.** Section 6.4 of `the specification` names two more scenarios: `hot` sends most orders to one symbol, and `burst` sends many orders in a few seconds. Both are not played yet. All numbers here are for orders that are spread evenly.
- **The newer libraries.** No step was played with them yet.
- **The exact limit.** Before the change it is between 350 and 400, and after it between 800 and 1,000. No rate between them was played.
- **How much a result can change.** Near the limit, equal steps differ a lot: the wait p99 at 400 was 1,377 and 3,424 ms in the first two runs, and at 800 it was 587, 3,295 and 695 ms after the change.
- **Whether 400 also fails without the slow reads.** All nine steps at 400 before the change failed, but each of them had slow reads or busy other programs when its queue began. [`others-at-400.csv`](raw/load-test/batch-20/others-at-400.csv) shows both for every two seconds.
- **Whether more connections, or some only for the engine, move the break point.** This would be the next change to try.
- **What a busy Mac does to 800.** In the disturbed step 33, other programs used 1.91 CPUs, and 800 failed with 16,520 orders waiting. So it seems that 800 needs the computer almost for itself.
- **What another batch size does.** Only 1 and 20 were measured.
- **A long time.** Each rate was measured for one minute, not for hours.

## Limits

- **One small computer.** k6, the service, PostgreSQL and Kafka share it. The numbers show the shape of the problem, not the speed of a server. How a server compares was not measured.
- **The disk.** PostgreSQL runs in a small virtual machine on a Mac. Its disk writes are less strict than on a server: a commit does not wait until the data is on the SSD for good, and that takes less time.
- **One thread for each symbol.** One symbol can never be faster than one thread.
- **A kill is not a power cut.** The crash drill stops processes with `kill -9`. The operating system still writes what PostgreSQL gave to it.
- **One PostgreSQL server without a copy.** If its disk is lost, the exchange is lost.
- **One Kafka broker.** Lost messages are sent again from the database, not from a second broker.
- **No login.** Who reaches the ports can also make deposits and write messages to Kafka, and the engine trusts these messages.
- **An old version of Spring Boot.** Free support for Spring Boot 3.5 ended on 2026-06-30. Version 3.5.16 stays here to keep the chosen parts. A public service should move to Spring Boot 4.
- **No memory left.** When Java has no memory left (`OutOfMemoryError`) in an engine thread, and this happens outside a batch, all four engine threads stop. The health check then says `DOWN` until somebody starts the service again. No order is lost: after the restart, the engine goes on in the right order.

## How to repeat it

You need the tools of `the plan`, section 1, a running Docker, and the free ports 8080, 15432 and 19092. A step takes about two minutes.

`run.sh` always plays the last commit. To measure the service of this page, make a clone of the repository and check out the commit of the step there. The script also adds a line to `raw/load.csv`. In a clone, nobody can take this line for a result of this page.

```bash
./load/run.sh spread 400

# similar orders as in this step of run 1, with the seed from its file
SEED=1798523228 ./load/run.sh spread 400
```

The **seed** is the number from which k6 makes its random orders. Two steps with the same seed are similar, but not the same: a few orders, and which orders are cancelled, depend on how fast the replies come.

For each step there is a file with its seed and all its numbers, for example [`run-1-03-spread-400.txt`](raw/load-test/run-1-03-spread-400.txt) for the third step of run 1.
