# Load test: results

**The question.** How many new orders per second can the exchange handle on one small computer, with the settings it started with?

**The answer.** 350 orders per second passed in both runs, and 400 failed in both. At 400, the replies were still fast and no order was lost. But some orders waited too long for the engine: the slowest 1% waited about 1.4 seconds or more in the first run, and about 3.4 seconds or more in the second one. The limit is 1 second.

**After one change** in the settings, the published speed is 800 orders per second, the highest rate that passed. But 800 is the edge: it passed in two of its four runs. Other programs disturbed one of the two runs that failed. Of the three runs that count, the middle one passed. 1,000 failed in all four runs. See [After one change](#after-one-change-up-to-20-commands-in-one-transaction).

Nothing was tuned for the first two runs. This page belongs to section 6.4 of [`the specification`](../../the specification). All results come from [`raw/load.csv`](raw/load.csv) and the files in [`raw/load-test`](raw/load-test). The five lines of `load.csv` with the commit `be51846c1e95ae8c5cf614f39249c5c9bbc01ab7` belong to the part [Why 400 fails](#why-400-fails). The 38 lines with the commits `5ecd7dcb7cf9311136706c41bcc92962b6f399c7` and `27f3321113fe9cb872a8d6d83d4b0120906e1cf9` belong to the part [After one change](#after-one-change-up-to-20-commands-in-one-transaction).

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

All settings are those of section 5.4 of `the specification` at that time. Later, `batch-size` was changed to 20 there. The full list is in [`machine-and-settings.txt`](raw/load-test/machine-and-settings.txt).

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

## Why 400 fails

**The bottleneck.** Each of the four engine threads settles one command at a time, and makes 6 to 12 trips to the database for it, one after the other. So at 400 orders per second a thread has almost no time left. Then anything that costs it a little more time decides whether a step fails.

- A **command** is an order or a cancel. To **settle** it means to match it and to store the result.
- A **trip** is one question to PostgreSQL and the way back of the answer.
- A **partition** is a fixed quarter of the symbols. Each engine thread works for one partition, so it cannot help another thread.

Five more steps were played to find this, after the two runs above and on the same day. The commit was `be51846c1e95ae8c5cf614f39249c5c9bbc01ab7`, with the same service and the same settings. **A recorder was running:** it read the database, the service and the computer up to ten times a second. So these steps do not belong to the runs above. All waits are in milliseconds.

| Step | Orders per second | Wait p50 | Wait p99 | Orders waiting at the end | Audit | Result |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 350 | 23 | 380 | 6 | clean | pass |
| 2 | 400 | 64 | 968 | 16 | clean | pass |
| 3 | 200 | 15 | 32 | 1 | clean | pass |
| 4 | 400 | 111 | 2,721 | 9 | clean | **fail** |
| 5 | 400 | 1,077 | 3,515 | 181 | clean | **fail** |

No step was left out or repeated because of its result. Two trial steps at 100 had tested the recorder before, in a clone of the repository. Both passed, and their lines are not in `load.csv`. Steps 1 to 4 were planned before the first one. Step 5 came later, to measure single trips. One step at 400 passed, but it was only 32 ms below the limit. At 350 and 200, the wait p99 is close to the runs without a recorder. The recorder used 0.09 to 0.11 of the 8 CPUs of the Mac. Its part in the virtual machine was not measured. Each step started when the load of the Mac was below 5, the highest was 4.99.

The files are in [`raw/load-test/bottleneck`](raw/load-test/bottleneck), and each one says how it was made. The recorder itself is not in the repository.

### When the long waits come

They start in the first seconds, not at the end. **Arriving** is the number of commands that come in each second. **Room** is the number that the four threads together can settle in a second when they never have to wait for work. It adds up four threads that cannot help each other, so one partition can have a long queue while the others have none.

| Seconds | Step 2: arriving | Room | Wait p99 | Step 4: arriving | Room | Wait p99 | Step 5: arriving | Room | Wait p99 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 to 10 | 414 | **404** | 985 | 417 | **398** | 1,538 | 418 | **383** | 1,245 |
| 10 to 20 | 415 | 440 | 1,017 | 420 | **410** | 2,765 | 432 | **406** | 1,997 |
| 20 to 30 | 414 | 419 | 499 | 421 | 432 | 2,755 | 437 | **387** | 3,567 |
| 30 to 40 | 413 | 455 | 594 | 419 | 470 | 2,139 | 440 | 478 | 3,530 |
| 40 to 50 | 412 | 478 | 118 | 415 | 473 | 1,119 | 429 | 474 | 2,528 |
| 50 to 60 | 413 | 484 | 101 | 413 | 462 | 149 | 426 | 457 | 1,624 |

Where the room is **smaller** than what arrives, the queue grows. In step 5, up to 417 commands waited in one partition. Later there is more room, but only a little more than needed, so a long queue takes tens of seconds to go away. This is why few orders are waiting at the end of the minute. In step 2, one slow second (second 29) made the queue grow again for a short time, although there was enough room on average. At 350, there was room for 400 to 527 commands a second. The busiest ten seconds had 363 a second, and the busiest single second had 390.

**One slow order.** The slowest order of step 5 was matched 3,614 ms after it was stored. After 23 ms it was marked as sent to Kafka. Then the thread first had to settle the 413 commands before it, with 3,510 trips. The last of them was done after 3,611 ms. The order itself then took 6 ms.

### Which partition waits

| | Step 2 | Step 4 | Step 5 |
| --- | --- | --- | --- |
| Wait p99 of the four partitions | 515, 325, 499, **1,001** | 428, 650, **2,765**, 705 | 2,952, 1,515, 2,056, 3,564 |
| Orders that waited more than 900 ms | 616, all in one partition | 3,474, all in one partition | 14,048, in all four |
| The likely reason | More commands: 113 a second in the first ten seconds, the others had 98 to 102 | Slow reads: they cost 1.1 ms for each command in the first ten seconds and 1.8 ms in the next ten, in the others at most 0.1 ms | Slow reads: up to 2.0 ms for each command, at some time in every partition |

**The slow reads.** To change one order, the engine sometimes read the whole table of orders. In seconds 20 to 30 of step 5, that was 6,578 rows for each command on average. PostgreSQL chose this way when the table was almost empty. It seems that each connection keeps such a choice until PostgreSQL has counted the table again, which was in second 30. This would explain why it does not hit all partitions at once.

These reads can decide whether a step passes, but they are not the only cause. A calculation takes their time out of the recorded steps, in three ways. Step 4 then has a wait p99 of 631 to 664 ms and passes. Step 5 has 1,169 to 1,431 ms: it still fails, but maybe only just. If each read cost 20% less or more, it would be 631 to 1,053 ms and 1,002 to 1,819 ms, so even step 4 could stay just over the limit. The three ways share most of their data, so they do not prove each other. The true effect can also be larger, because the reads take CPU time from everything else.

Step 2 had almost none of these reads in its first 20 seconds. In seconds 10 to 20 its wait p99 was still 1,017 ms, but it passed, because over the whole minute it was 968 ms.

### Evidence 1: the time follows the number of trips

This comes from the log of the service: the time from one commit to the next, when the next command was already waiting.

| Command | Trips | Step 2 | Step 4 | Step 5 |
| --- | --- | --- | --- | --- |
| Order without a trade | 6 | 6.7 ms | 6.8 ms | 7.0 ms |
| Cancel of an order that is already done | 6 | 6.7 ms | 6.3 ms | 6.3 ms |
| Cancel that takes an order back | 11 | 11.0 ms | 11.1 ms | 11.2 ms |
| Order with trades | 12 | 12.2 ms | 12.3 ms | 12.5 ms |

Twice as many trips take 1.8 times as long. What is inside the trips hardly matters: in step 5, an order with 1 trade took 12.4 ms, and an order with 4 trades 13.0 ms.

In step 5, another program measured one empty trip from the Mac, on the same way as the service: 0.95 ms on average. Inside the virtual machine, next to PostgreSQL, it was 0.21 ms. So most of a trip is the way between the Mac and the virtual machine. After each command, the thread also waits 1.2 ms for Kafka. Together, 6 trips should take 6.9 ms and 12 trips 12.6 ms. This is almost exactly what the table shows for step 5.

**A trip gets slower when the load grows.** These are the first 30 seconds of each step:

| Orders per second | 200 | 350 | 400 (steps 2, 4 and 5) |
| --- | --- | --- | --- |
| Time in the database for each trip of the engine | 0.57 ms | 0.79 ms | 0.93, 0.96 and 1.04 ms |
| CPUs in use in the virtual machine, of 4 | 1.27 | 2.31 | 2.57, 2.58 and 2.61 |
| Share of the time in which a program there waited for a CPU | 7% | 29% | 38%, 38% and 40% |
| Share of the CPUs of the Mac in use | 67% | 78% | 73%, 82% and 81% |

So the CPUs are not full, but the programs get in each other's way, and this is the likely reason why each trip takes longer. The slow reads are a part of the times of steps 4 and 5.

### Evidence 2: PostgreSQL waits for the engine

This comes from the other side: the list of sessions that PostgreSQL keeps, read ten times a second. It shows what PostgreSQL did while a transaction of the engine was open.

| PostgreSQL | Step 2 | Step 4 | Step 5 |
| --- | --- | --- | --- |
| waited: its answer or the next question was on the way | 85.2% | 83.4% | 83.9% |
| worked on a question | 9.2% | 11.2% | 12.5% |
| wrote the commit | 5.6% | 5.4% | 3.6% |

If PostgreSQL or its disk were too slow, most of the time would be in the second or third row. The engine is not busy either. While orders waited, three pictures of the four engine threads were taken in each of these steps. That makes 36 looks at a thread: 28 times it waited for an answer of PostgreSQL, 7 times for Kafka, and once it worked. A thread used 4.8% to 5.7% of one CPU. So both sides wait, and the time is lost on the way between them.

### The other suspects

| Suspect | What was measured in the three steps at 400 |
| --- | --- |
| One commit for each command | The right place, but the wrong reason. The commit is 3.6% to 5.6% of the open time, and the disk of the virtual machine needs 0.13 ms for one flush. The trips around the commit cost the time. |
| Too few connections | No request waited for a connection in any of the 62 samples of each step. At 350, it happened in 2 samples. |
| The timer that sends to Kafka | Half of the commands were marked as sent within 17 ms, 99% within 36 ms. This is most of the wait at 200 orders per second, but not seconds. |
| One busy symbol | Not over the whole minute: the busiest partition had 4% more commands than the quietest in each of the three steps. But near the limit, ten busy seconds of one partition are enough for a long queue, see step 2 above. |
| Locks on one balance | At most 2 waiting sessions in about 600 samples of each step. |
| The disk stands still | The longest time without any commit of the engine was 63 ms. |
| Garbage collection of Java | The longest pause was 6 ms. |
| Checkpoints, when PostgreSQL writes all changed data to its files | None during a step. |
| Not enough CPU | Not ruled out as a part of the problem. The CPUs were not full, but the competition for them seems to make each trip slower, see evidence 1. |
| Slow start | It is a part of the problem. In every step at 350 and 400, the first ten seconds had the least room. But the room is also small later. |

### What should change this

This was written before the change was made. **One change:** raise `exchange.engine.batch-size` from 1 to 20. Then a thread takes all commands of its partition that the Kafka client has already fetched, up to 20, and settles them together. They share the same trips, so a queue makes the engine faster for each command.

| | Now | Expected |
| --- | --- | --- |
| Wait p99 at 400 | 968, 2,721 and 3,515 ms | below 100 ms |
| Commands in one transaction at 400, on average | 1.00 | about 2 |
| Break point | 400 | between 600 and 800 |

What counts is the middle result of three runs, as section 6.4 of `the specification` says. For the wait p99 at 400:

- **Below 100 ms:** as expected. This does not prove the explanation, because the change works on both causes: the commands of a batch share their trips, and also one slow read.
- **100 to 200 ms:** the direction is right, but the size was not.
- **Above 200 ms:** the explanation on this page is wrong.

So these things must be recorded before and after the change: the rows read for each command, the wait p99 of each partition, the commands in one transaction, the trips and the time of each transaction, and the CPUs in use in the virtual machine. The change is kept only if the break point moves by more than 10%, as the same section says.

The first two numbers come from a calculation that sends the recorded commands through a simple model of the four threads. With one command at a time, the model gives a wait p99 of 938, 2,631 and 3,531 ms for steps 2, 4 and 5. This is close, but its times were taken from the same steps. For step 1 at 350 it gives only 156 ms, where 380 was measured: the long waits there came from three slow seconds, and the model uses averages of ten seconds. With averages of two seconds it gives 370 ms. With up to 20 commands, it gives 40 ms for steps 2, 4 and 5, and up to 65 ms if each trip takes 1.5 times as long. The model has no slow first second, so 100 ms is the more careful number.

The break point is only a rough guess. The next limit should be the CPUs of the virtual machine. In a straight line from 200 to 400, all 4 would be busy at a little over 600. Trips get slower before that, but there are also fewer of them for each order.

**What the change must not break.** It touches rules 2, 3, 4, 6, 7 and 10 of section 2 of [`the working rules`](../../the working rules): one transaction now holds several commands with their ids, trades and ledger lines, and an error takes all of them back. These things must be looked at:

- `exchange-proof/sabotage/judge.sh` judges crashes of a version that was broken on purpose. It allowed at most 30 trades without their money after a crash, because each of the four threads settled only one command at a time. With 20, a crash can hit up to 80 commands. Since the change, the script allows one batch in each partition instead, and it reads the size of a batch from `application.yaml`.
- `CrashPointDrill` counts calls until it crashes the service inside or right after a transaction. With several commands in each transaction there are fewer calls, so these crashes come later, and the counts must be looked at again.
- `ExchangeConfigTest` and `OrderCommandConsumerIT` expect the value 1, and section 5.4 of `the specification` names it.
- One bad command now also holds up the other commands of its batch.
- The full crash drill must stay green, above all the crashes in the middle of a transaction and before Kafka knows about it. The audit must be clean after every step.
- Rows of balances stay locked longer, so the reply p99 must be watched too.

## After one change: up to 20 commands in one transaction

**The result.** With this one change, the break point moves from 400 to 1,000 orders per second, and the published speed from 350 to 800. At 400, the wait p99 falls from 2,686 to 44 ms. Section 6.4 of `the specification` keeps a change only if the break point moves by more than 10%. So this one stays. But 800 is the edge: one of its three counted runs failed, and so did a fourth one, which other programs disturbed. See [The new break point](#the-new-break-point).

**What was changed.** Only the value of `exchange.engine.batch-size`, from 1 to 20. Before, an engine thread settled one command in each transaction. Now it takes the commands of its partition that the Kafka client has already fetched, up to 20, and settles them together. They share the trips to the database. The part [Why 400 fails](#why-400-fails) explains why this should help.

### How it was measured

All 38 steps were played on 2026-12-29 from 11:48 to 14:22 UTC, with the recorder of the part above. **Before** is commit `5ecd7dcb7cf9311136706c41bcc92962b6f399c7` with batch size 1. **After** is commit `27f3321113fe9cb872a8d6d83d4b0120906e1cf9` with batch size 20. In the service, only this value is different. Computer and versions are those of [Where and when](#where-and-when).

- **In turns.** Before and after were played directly after each other, three times at 400 and three times at 350. So a slow hour of the Mac hits both. The middle result of three counts.
- **Quiet Mac.** The Mac was also used for other things. A step started only when the load of the last minute was below 5, and when all programs outside of the test used less than one CPU together.
- **Disturbed steps.** When these programs used more than one CPU on average in the 60 measured seconds, the step was called disturbed. Then both steps of its pair were played again, and the first two do not count. A script decided this from the CPU alone, before anybody had seen the result.

The limit of one CPU was in the script before the first step. No step is left out here. One trial step at 100 had tested the scripts before, in a clone of the repository, and its line is not in `load.csv`. The audit was clean after every one of the 38 steps.

### Before and after

All times are in milliseconds.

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

### The new break point

These steps have batch size 20. As in the first runs, the rate was doubled until a step failed. Then came three rates in between, and then the last good rate and the break rate until each had three results that count.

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

Both rates were played four times, because one step of each was disturbed. Three steps of each count. At 800, the middle one has a wait p99 of 695 ms: a pass. At 1,000, it is 26,084 ms: a fail.

**800 is the edge.** It failed in two of its four runs. One of them was disturbed (step 33), but in the other one, other programs used only 0.60 CPUs (step 34). With every step counted, the first three runs at 800 are a pass and two fails. Then 800 would be the break point. The published speed would be 400, because nothing between 400 and 800 was played. The change would still be kept: the break point must move by more than 10%, and it would move from 400 to 800.

| | Before | After |
| --- | --- | --- |
| Break point | 400 | 1,000 |
| Published speed | 350 | 800, but only 2 of its 4 runs passed |

All failed requests at 1,000 and above got the reply `503`. The service refuses new orders when 20,000 commands wait. This is what it should do when too much comes. In the disturbed steps 1 and 33, 22 and 20 requests got the reply `500 INTERNAL_ERROR`, because no connection to the database was free for 3 seconds.

### Expected and measured

| | Before | Expected | After | |
| --- | --- | --- | --- | --- |
| Wait p99 at 400, middle of three | 2,686 ms | below 100 ms | 44 ms | right |
| Commands in one transaction at 400 | 1.00 | about 2 | 1.89 to 2.01 | right |
| Break point | 400 | between 600 and 800 | 1,000 | **wrong**, it is higher |
| CPUs of the virtual machine | 2.5 to 2.6 of 4 at 400 | all 4 busy at a little over 600 | 3.3 to 3.4 of 4 at 800 | **wrong**, they last longer |
| The next limit | | the CPUs of the virtual machine | all connections to the database are in use, and the CPUs are nearly busy too, see below | open, the recordings cannot separate them |

The model had given a wait p99 of 40 to 65 ms at 400 with up to 20 commands. Measured were 43 to 48 ms.

**What happened inside.** These are the three counted pairs at 400:

| | Before | After |
| --- | --- | --- |
| Trips in one transaction | 8.63 to 8.65 | 9.75 to 9.84 |
| Trips for one command | 8.63 to 8.65 | 4.90 to 5.17 |
| Time of one transaction | 7.5 to 8.1 ms | 8.2 to 8.9 ms |
| Time for one command | 7.5 to 8.1 ms | 4.4 ms |
| Share of the time in which an engine thread has work | 78% to 82% | 45% |
| Wait p99 of a partition, from the fastest to the slowest | 345 to 2,881 ms | 41 to 53 ms |
| Rows of the table of orders read for one command by reading the whole table | 0, 995 and 204 | 1,659, 1,538 and 1,165 |
| CPUs in use in the virtual machine, of 4, with those that only wait for the disk (0.10 before and 0.08 after) | 2.53 to 2.59 | 2.12 to 2.15 |
| Share of the time in which a program there waited for a CPU | 36% to 38% | 24% to 25% |
| Share of the CPUs of the Mac in use | 71% to 78% | 63% to 66% |

This fits the explanation, but it does not prove it. The change works against the trips and also against the slow reads, so a good result was expected with both. A transaction takes about as long as before, but it settles two commands. So each command costs a little more than half of the time, and the threads have room again. No partition has a long queue any more.

**Does 400 also fail without the slow reads?** The part above could not separate these reads from the trips, and this question is still open. All nine steps at 400 before the change failed, but each of them had slow reads or busy other programs when its queue began:

- Step 7 had almost none of these reads. In its first 30 seconds, other programs used about 0.1 CPUs. The wait p99 of each ten seconds was 554, 336 and 238 ms then, so below the limit. In the last 30 seconds, they used 1.0 to 1.1 CPUs, and it was 1,714, 2,274 and 2,889 ms. On average this is below one CPU, so the step counts.
- Steps 5 and 21, which do not count, had almost none of these reads either. But the Mac was busy from the start.
- In steps 3, 15 and 23, other programs used only 0.1 to 0.3 CPUs in the first ten seconds, but the reads were there when the queue began. Step 3 does not count.
- Steps 1, 13 and 19 do not count. In step 1, both were there from the start. In steps 13 and 19, the reads were there first: other programs used 0.1 to 0.7 CPUs in the first six seconds, and more than one in the next six.

After the change, there were more of these reads than before, and the waits were still short. So the reads do little harm as long as the threads have room. [`others-at-400.csv`](raw/load-test/batch-20/others-at-400.csv) shows both causes for every two seconds.

**The warm-up** is shorter too. Its wait p99 was 509 to 1,193 ms in the six counted steps before the change, and 197 to 298 ms in the six after it.

### Why 1,000 fails

**Most likely, the connections are used up.** The service has at most 20 connections to PostgreSQL, and the requests and the engine share them. The six counted steps show it:

| | Steps at 800 | Steps at 1,000 |
| --- | --- | --- |
| Threads that waited for a free connection, on average | 10 to 34 | 146 to 170 |
| Time until a thread got a connection, on average | 8 to 28 ms | 114 to 126 ms |
| Open transactions of the four engine threads, on average | 2.5 to 3.0 | 1.0 |
| Open transactions of everything else, on average | 13 to 15 | 16 |
| Time of one transaction of the engine, with the wait for a connection | 29 to 43 ms | 118 to 144 ms |
| Commands in one transaction | 6.5 to 9.4 | 19.7 to 19.8 |
| Commands settled in a second, on average | 822 to 830 | 527 to 639 |

At 1,000, an engine thread waits for a connection most of the time, because the requests hold nearly all of them. So the exchange settles **fewer** commands than at 800, although more come. In the first 30 seconds, it settled only 301 to 481 a second, while 1,007 to 1,141 came. The queue grew until the service refused new orders. After that, it settled 645 to 1,094 a second. The batches are full at 20, so a larger batch alone is no sure help.

**The CPUs can be a part of it.** Busy CPUs make every transaction longer, so the connections are also held longer:

- **The virtual machine** used 3.2 to 3.4 of its 4 CPUs at both rates. In 0.06 to 0.08 of them, a CPU only waited for the disk. Already at 800, a program there waited for a CPU in 70% to 72% of the time. At 1,000, it was 66% to 67%.
- **The whole Mac** was 84% to 85% busy at 800, and 86% to 91% at 1,000. At 400, it was 63% to 66% after the change.

What was used up first was not measured, and the recordings cannot separate these causes.

**The step at 800 that failed.** Step 34 failed in the same way, but only for a short time. In seconds 10 to 20, the engine settled 580 commands a second, while 845 came. From second 11 to second 20, between 54 and 185 threads waited for a connection, and in the 20 seconds after that at most 37. The queue grew to almost 3,000 commands, and at second 31 it was gone. The reply p99 of the two runs that passed was 150 and 179 ms, and the limit is 200.

### What the change cost

- **Replies:** at 400, the reply p99 went from 24 to 31 ms down to 19 to 23 ms. At 350, it was higher after the change in all three pairs: 16, 84 and 34 ms instead of 15, 21 and 18. The middle value went from 18 to 34 ms. Most seconds were not slower: in the middle one of the 60 seconds, the service needed 5.6 to 6.3 ms for a request on average, and 6.3 to 6.8 ms before the change. But there were more seconds with an average above 12 ms: 0, 18 and 4 instead of 1, 1 and 1. In step 18, other programs used 1.0 to 3.1 CPUs in all of these seconds. In step 26, they used 0.7 to 1.6 CPUs in three of them, but only 0.3 in the last one. In steps 11 and 12, the reply p99 is nearly the same (15 and 16 ms). So the other programs are the likely reason for most of the difference, but not for all of it. These six steps cannot prove that the change costs nothing at 350. The seconds are in [`requests-at-350.csv`](raw/load-test/batch-20/requests-at-350.csv).
- **Errors reach further:** an error takes back up to 20 commands instead of one. Then all of them are settled again. In the counted steps, the engine had no error. In two disturbed steps, one before the change (1) and one after it (33), an engine thread got no connection for 3 seconds. The partition went on by itself after 2 and 3 seconds, and the audit was clean.
- **Crashes:** the crash drill in quick mode is green with batches of 20. All 17 rounds lost nothing and doubled nothing, see [`quick-drill.txt`](raw/load-test/batch-20/quick-drill.txt). The full drill was played with this value later, on 2026-12-29 and 2026-12-30: 210 rounds, and all of them were green, see the [page of the crash drill](crash-drill.md#played-again-with-batches-of-20-and-newer-libraries).

### What is still not known

- **Whether more connections, or connections only for the engine, move the break point.** This would be the next change to try. It was not tried here.
- **The exact limit.** It is between 800 and 1,000. No rate between them was played.
- **Why 400 failed before the change.** Both the many trips and the slow reads are possible reasons, see above. No step shows a failure at 400 without slow reads and without busy other programs.
- **What a busy Mac does to 800.** In the disturbed step 33, other programs used 1.91 CPUs, and 800 failed with 16,520 orders waiting. So it seems that 800 needs the computer almost for itself.
- **What another batch size does.** Only 1 and 20 were measured. In the counted steps at 400, no transaction had more than 13 commands, so there a limit above 13 should change little.
- **Why the whole table of orders is still read.** The reads were not looked at again.

The files are in [`raw/load-test/batch-20`](raw/load-test/batch-20). [`steps.csv`](raw/load-test/batch-20/steps.csv) has all 38 steps, and each file says how it was made.

## What the numbers do not show

This list is about the steps before the change. What is not known after it stands at the end of the part above.

- **The speed of a server.** Everything shared one small computer, and k6 took a part of it. PostgreSQL ran in a virtual machine, and a commit there does not wait until the data is on the SSD of the Mac for good. That takes less time than waiting for this SSD would take. How a server compares was not measured.
- **The exact limit.** It is somewhere between 350 and 400. No rate between them was played.
- **Why 400 fails, from the two runs alone.** They measured how long orders waited, not where. The reason comes from five later steps with a recorder, see [Why 400 fails](#why-400-fails). It was found only on this computer, where most of a trip to the database is the way into the virtual machine. If this way is shorter, the limit should be higher, but this was not measured.
- **How much a result can change.** There are only two runs, both within the same half hour. Near the limit they differ a lot: the wait p99 at 400 was 1,377 and 3,424 ms, and at 350 it was 192 and 490 ms.
- **A long time.** Each rate was measured for one minute, not for hours.
- **Other kinds of load.** The orders were spread evenly over the symbols, at a constant rate.
- **A computer without other work.** Other projects use the same Mac. A step started only when the load of the last minute, as macOS counts it, was below 5. The highest value at a start was 4.90.

## How to repeat it

You need the tools of `the plan`, section 1, a running Docker, and the free ports 8080, 15432 and 19092. A step takes about two minutes.

`run.sh` always plays the last commit. After a later change, the same command measures another service. To measure the service of this page, make a clone of the repository and check out the commit of the step there. Each line of `raw/load.csv` has its commit.

The script also adds a line to `raw/load.csv`. In a clone, nobody can take this line for a result of this page.

```bash
./load/run.sh spread 400

# similar orders as in this step of run 1, with the seed from its file
SEED=1798523228 ./load/run.sh spread 400
```

The **seed** is the number from which k6 makes its random orders. Two steps with the same seed are similar, but not the same: a few orders, and which orders are cancelled, depend on how fast the replies come.

`raw/load-test` has one file for each step, for example [`run-1-03-spread-400.txt`](raw/load-test/run-1-03-spread-400.txt) for the third step of run 1. It has the seed, all numbers of the step, and the load of the Mac before and after it.
