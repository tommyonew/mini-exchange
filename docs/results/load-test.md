# Load test: results

**The question.** How many new orders per second can the exchange handle on one small computer?

**The answer.** It depends on the kind of load. It passes at 800 orders per second when they are spread evenly over 8 symbols, and at 700 when most of them are for one symbol. No counted test of a sudden peak passed.

| Kind of load | Published speed: the highest rate that passes | Break point: the lowest rate that fails |
| --- | --- | --- |
| `spread`: evenly over 8 symbols | 800 | 1,000 |
| `hot`: 80% of the orders for one symbol | 700 | 800 |
| `burst`: 500 orders per second, and 3,000 for five seconds | none found | fails, and also with half of both numbers |

**In a peak, clients wait for seconds.** Both peaks broke three limits. In the larger one:

- 99% of the replies came within 3.1 to 3.5 seconds (limit: 0.2).
- 99% of the orders were matched within 5.3 to 5.4 seconds (limit: 1).
- About 10,000 requests, 20% to 22% of all, could not be sent (limit: 0).

But no order was lost and none was refused, and about 6 seconds after the peak the queue was gone.

With the settings it started with, the exchange was slower: 350 passed in both runs, and 400 failed in both. One change moved the limit: the engine, the part that matches the orders, now stores the results of up to 20 orders and cancels in one transaction. Before, it was one. When this was measured first, with older libraries, 800 passed in only two of four runs. In the last run it passed in all three.

After every test on this page, also after those that failed, a check of the whole database found nothing wrong.

This page belongs to section 6.4 of the specification, which is not part of this repository. All results come from [`raw/load.csv`](raw/load.csv) and the files in [`raw/load-test`](raw/load-test).

## What was measured

A client sends an order. The exchange stores it and replies. Orders and cancels then go through Kafka, a system that passes on messages, to an engine. The engine matches the order with other orders. The reply does not wait for that. So there are two times:

- **Reply:** from the request of the client to the answer.
- **Wait:** from the moment when the service starts to store the order to the moment when the engine has matched it and starts to write the result. The time to write that result is not part of the wait.

The times are given as p50, p95 and p99. A p99 of 20 ms means that 99% were done within 20 ms.

One step tests one rate, for example 200 new orders per second:

1. Start with an empty database, an empty Kafka and a new service. Give 2,000 accounts cash and shares.
2. **Warm-up:** send 200 orders per second for 30 seconds, and wait until all are processed. A new Java process is slow at first, and this should not decide the result.
3. **Measure:** send orders at the rate of the step for 60 seconds. One request in ten is a cancel and comes on top of the rate.
4. Wait until all orders are processed. Then the **audit** checks the whole database with ten queries. For example, all money and all shares must add up.

There are three kinds of load:

- **`spread`:** the orders are spread evenly over 8 symbols.
- **`hot`:** 80% of the orders are for one symbol, ALFA.
- **`burst`:** half of the number for 60 seconds, and in the middle 5 seconds with 3 times the number. Its number is the break point of `spread`. So `burst` 1,000 means 500 orders per second, and 3,000 in the peak.

The load is **open**: the load generator k6 sends each request on time, also when earlier replies are late. So a slow service cannot slow down the test and hide.

A step passes when all five conditions are true:

| Condition | Limit |
| --- | --- |
| Reply, p99 | at most 200 ms |
| Failed requests | less than 0.1% |
| Requests that k6 could not send, because too many replies were missing | 0 |
| Wait, p99 | at most 1,000 ms |
| Audit | finds nothing |

The rate was doubled from 100 until a step failed. Then came three rates between the last good one and the failed one. The last run of `spread` played only 400, 600, 800 and 1,000, because the others were known.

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

All settings are those of section 5.4 of the specification. Only `batch-size`, the most commands in one transaction, was changed. The full list is in [`machine-and-settings.txt`](raw/load-test/machine-and-settings.txt).

All steps were played on 2026-12-29, in UTC. In `load.csv`, the commit says which part of this page a step belongs to:

| Part | Steps | Time in UTC | `batch-size` | Commit | In the files |
| --- | --- | --- | --- | --- | --- |
| [The last run](#the-last-run) | 29 | 19:37 to 22:39 | 20 | `ca7eb3594ab48be7f296ecbf7efff79cf7d0275a` | `4caf68d` |
| [The first two runs](#the-first-two-runs) | 12 | 05:42 to 06:11 | 1 | `88ff3cbac9afecec28bd003c5bd06dff599b3d2d` | `62a1dcc` |
| [Why 400 fails](#why-400-fails) | 5 | later that day | 1 | `0d3e9f1a0aedbbafd44c3566f566a7722bae4476` | `be51846` |
| [After the change](#after-the-change), before | 38 together | 11:48 to 14:22 | 1 | `effbec38e23609a99310bfb272373ba66e340015` | `5ecd7dc` |
| [After the change](#after-the-change), after | | | 20 | `1fc10218c0d25d006c0824691337a74b558660e8` | `27f3321` |

The files in `raw` have other names for the commits, because the runs were made in my private working copy. This repository has the same code. Only the working documents and one test that reads them are left out.

**Libraries.** The last run used the PostgreSQL driver 42.7.15, Tomcat 10.1.63 and Jackson 2.21.10. All earlier steps used 42.7.11, 10.1.55 and 2.21.4. They were changed because of security reports, like four small ones that take no part in an order. The newer driver sends `BEGIN`, the start of a transaction, together with the first statement. The service of the last run also has a small new filter that refuses requests from foreign web pages. So its numbers are not strictly comparable with the earlier ones.

**A shared Mac.** Other projects use the same computer. A step started only when the load of the last minute, as macOS counts it, was below 5. For the 38 steps around the change and for the 29 steps of the last run, there were two more rules:

- A step started only when all programs outside of the test together used less than one CPU.
- When they used more than one CPU on average in the 60 measured seconds, the step was called **disturbed**. It is shown, but it does not count. It was played again, and around the change also the other step of its pair. A script decided this from the CPU alone, before anybody had seen the result. The limit was in the script before the first step.

Five trial steps had tested the recorder and the scripts before: four with 100 orders per second, and `burst` 200. All passed, but they do not count, see [`trials.csv`](raw/load-test/trials.csv). No step of the runs on this page is left out, and none was repeated because of its result.

More steps were played while the load script was built, and during reviews. Six steps of the reviewers had the settings of the first two runs, see [`review-steps.csv`](raw/load-test/review-steps.csv). They do not count, because they were not part of a planned run. But one of the four at 400 passed.

## The last run

A rate passes when at least two of its three counted steps pass. Only the rates next to the limits were played three times. The other rates have one counted step. All times on this page are in milliseconds.

A recorder ran in all 29 steps and read the database, the service and the computer up to ten times a second. Its cost in the virtual machine was not measured.

Eight of the 29 steps were disturbed. Each of them had the same result as the counted steps of its rate. The largest foreign program was `ANECompilerService`, a part of macOS: it used 0.37 to 0.97 CPUs in the disturbed steps, and up to 0.72 in the counted ones. So also many counted steps had to share the Mac, with up to 0.98 CPUs for other programs.

The time was over before the plan was finished. The third steps of `hot` 800 and `burst` 1,000 are missing. They could not change the result, because the first two had failed.

### Orders spread evenly

| Step | Orders per second | CPUs of other programs | Wait p50 | Wait p99 | Reply p99 | Failed requests | Orders waiting at the end | Result |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 400 | 0.27 | 15 | 45 | 20 | 0% | 7 | pass |
| 2 | 600 | 0.98 | 25 | 166 | 42 | 0% | 7 | pass |
| 3 | 800 | 0.29 | 70 | 348 | 128 | 0% | 32 | pass |
| 19 | 800 | 0.91 | 70 | **425** | 132 | 0% | 40 | pass |
| 27 | 800 | 0.95 | 70 | 545 | 134 | 0% | 43 | pass |
| 4 | 1,000 | 0.93 | 12,101 | 21,509 | 529 | 3.4% | 18,270 | **fail** |
| 20 | 1,000 | **1.53**, does not count | 20,677 | 26,857 | 797 | 11.8% | 19,819 | **fail** |
| 21 | 1,000 | **1.03**, does not count | 15,186 | 22,501 | 566 | 5.2% | 18,053 | **fail** |
| 22 | 1,000 | 0.93 | 14,737 | **21,779** | 398 | 2.9% | 19,915 | **fail** |
| 29 | 1,000 | 0.95 | 13,829 | 22,575 | 519 | 5.1% | 19,102 | **fail** |

The middle one of three is bold. At 1,000 the exchange breaks down: it settles 691 to 728 commands a second in the counted steps, and 822 to 824 at 800. All failed requests got the reply `503`, because the service refuses new orders when 20,000 commands wait. [Why 1,000 fails](#why-1000-fails) shows the likely reason.

### Most orders for one symbol

The symbol ALFA belongs to partition 0, together with one more symbol. So one engine thread gets 82% to 84% of all commands, and the other three share the rest.

| Step | Orders per second | CPUs of other programs | Wait p50 | Wait p99 | Hot partition: wait p99 | Slowest of the other three | Reply p99 | Result |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 5 | 100 | **1.14**, does not count | 13 | 23 | 23 | 26 | 9 | pass |
| 6 | 100 | **1.17**, does not count | 13 | 23 | 23 | 23 | 8 | pass |
| 7 | 100 | 0.18 | 13 | 22 | 22 | 22 | 8 | pass |
| 8 | 200 | 0.56 | 12 | 27 | 28 | 26 | 12 | pass |
| 9 | 400 | 0.21 | 14 | 75 | 80 | 55 | 18 | pass |
| 11 | 500 | **1.04**, does not count | 17 | 97 | 104 | 58 | 36 | pass |
| 12 | 500 | **1.01**, does not count | 17 | 93 | 104 | 63 | 35 | pass |
| 13 | 500 | 0.89 | 18 | 218 | 240 | 93 | 72 | pass |
| 14 | 600 | **1.03**, does not count | 22 | 183 | 192 | 113 | 53 | pass |
| 15 | 600 | 0.23 | 20 | 149 | 167 | 69 | 37 | pass |
| 16 | 700 | **1.24**, does not count | 50 | 651 | 671 | 197 | 82 | pass |
| 17 | 700 | 0.24 | 38 | **548** | 556 | 172 | 72 | pass |
| 24 | 700 | 0.25 | 33 | 462 | 475 | 178 | 87 | pass |
| 28 | 700 | 0.98 | 48 | 691 | 729 | 220 | 114 | pass |
| 10 | 800 | 0.96 | 5,966 | 9,883 | 9,888 | 266 | 125 | **fail** |
| 26 | 800 | 0.80 | 5,689 | 9,323 | 9,331 | 391 | 163 | **fail** |

**One partition falls behind, and the other three do not.** At 800, the hot partition got 734 and 736 commands a second, and its thread settled only 632 and 631. It worked the whole minute, almost always with full batches of 20, and up to 7,385 commands waited for it. In each of the other partitions, never more than 37 commands waited. Their threads had work in 59% to 61% of the time. So they had room, but they cannot help.

This is the limit of one thread for each symbol. No setting was changed for it.

The warm-up sends 200 orders per second. This is far from the limit of the hot partition: at this rate, its thread had work in 38% of the time.

### A sudden peak

| Step | Number | Wait p50 | Wait p99 | Reply p99 | Failed requests | Not sent by k6 | Most commands waiting | Queue gone after the peak | Result |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 18 | 1,000 | 27 | 5,376 | 3,477 | 0% | 10,273 | 5,849 | 6.1 s | **fail** |
| 25 | 1,000 | 26 | 5,307 | 3,061 | 0% | 9,431 | 6,134 | 5.9 s | **fail** |
| 23 | 500 | 17 | 4,000 | 1,518 | 0% | 1,269 | 5,127 | 2.5 s | **fail** |

All three steps count. Other programs used 0.85, 0.27 and 0.23 CPUs. “Queue gone” means that at most 20 commands waited. The p50 looks harmless, but 24% to 32% of all stored orders waited longer than 1 second.

Three conditions fail each time: the wait, the reply, and the requests that k6 could not send, because all its users still waited for a reply. Real clients would have met a very slow exchange there.

No request failed, no order was refused, and the audit was clean. The service refuses orders only when 20,000 commands wait.

**The intake breaks down in the peak.** In these five seconds, the service stored only 27% and 30% of the new orders that k6 wanted to send, and 66% in step 23.

**The engine breaks down too.** Before the peak, its four threads made 156 to 221 transactions a second, and in the peak only 6 to 25. They settled 85 to 480 commands a second, while 446 to 1,249 were stored. The end of the peak did not help at once: the engine stayed slow for 1 to 4 more seconds, and the queue was longest 1.5 to 4.1 seconds after the peak. Only then it settled up to 4,049 commands in one second. [`burst-seconds.csv`](raw/load-test/final/burst-seconds.csv) shows each second.

The likely reason is the same as at 1,000 orders per second: the requests take the connections to the database, and the engine waits in the same line. PostgreSQL shows this too: on average, others used 16.8 to 17.8 of the 20 connections in the peak, and 1.4 to 5.4 before it. In steps 18 and 25, the four engine threads had 0.5 open transactions in the peak, and 2.2 and 1.9 before it. In step 23 this evidence is weaker: 0.8 in the peak, and 0.9 before it, see [`bursts.csv`](raw/load-test/final/bursts.csv). When the service answered the recorder again, 182 to 184 threads were waiting for a connection. In the peak itself it did not answer, so this is not proven.

`burst` 500 was played only once, and nothing smaller counts: a trial with 200 passed with a wait p99 of 77 ms, but other programs used 1.39 CPUs.

### From the commit to the engine

These numbers show what the way through Kafka and the engine costs, in the counted steps:

| | `spread` 400 | `spread` 800 | `hot` 700 |
| --- | --- | --- | --- |
| From the commit of an order to its match, p50 | 10 | 56 to 57 | 25 to 38 |
| The same, p99 | 33 | 330 to 520 | 445 to 667 |
| Share of the engine's time in the database that is spent in the commit | 5.3% | 4.3% to 5.0% | 3.9% to 4.8% |
| Commands in one transaction | 1.90 | 5.90 to 5.96 | 5.21 to 5.50 |
| Commands that came twice | 0 | 0 | 0 |

About 10 ms is also the time between two turns of the timer that sends the orders to Kafka.

The commit times were corrected, because the virtual machine has a clock of its own. The waits in all other tables need no correction.

The files are in [`raw/load-test/final`](raw/load-test/final). [`steps.csv`](raw/load-test/final/steps.csv) has all 29 steps. The order of the open steps was changed once, between the two quiet times of the Mac, when 19 results were known: `burst` 500 came earlier, and steps that could not change a result came last. A new rule for steps with four disturbed tries was never used. The rules for what counts and what passes were not changed.

## The first two runs

Nothing was tuned. The second run played the same rates in the same order as the first one: 100, 200, 400, 250, 300, 350.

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

**How slow a new start is.** The warm-up is the same in each step: 200 orders per second on a service that has just started. Its waits do not count for the result. In the 12 warm-ups, the wait p99 was between 218 and 480 ms, and the median was 275. After the warm-up, it was 27 and 47 ms at the same rate. In the 29 warm-ups of the last run, it was between 157 and 590 ms, and the median was 234. So most orders are fast also after a new start, but the slowest ones wait much longer. The very first moment is not in these numbers, because the service had already stored 18,000 deposits. A real restart also has order books to build again.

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

Twice as many trips take 1.8 times as long.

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

These reads can decide whether a step passes. A calculation takes their time out of the recorded steps. Step 4 then has a wait p99 of 631 to 664 ms and passes. Step 5 has 1,169 to 1,431 ms and still fails, but maybe only just. This is not exact: if each read cost 20% less or more, step 4 would have 631 to 1,053 ms, so it could also stay just over the limit, and step 5 would have 1,002 to 1,819 ms. The true effect can also be larger, because the reads take CPU time from everything else.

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

The change works against the trips and also against the slow reads. So the good result fits the explanation, but it does not prove it. The first two numbers came from a simple model. For the step at 350, it was **wrong**: it gave 156 ms, and 380 was measured.

## After the change

These 38 steps came before the last run, with `spread`, the older libraries and the recorder. Before and after were played directly after each other, three times at 400 and three times at 350. So a slow hour of the Mac hits both. In the service, only `batch-size` was different. This was the first change that was tried, so there is none that did not help.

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

They show the same: at 400, all nine of these steps before the change failed, and all nine after it passed.

A transaction takes about as long as before, 8.2 to 8.9 ms instead of 7.5 to 8.1, but at 400 it settles two commands. So an engine thread has work in 45% of the time, and no longer in 78% to 82%.

**The slow reads are still there, and there are more of them.** In the counted pairs at 400, they were 0, 995 and 204 rows for each command before the change, and 1,659, 1,538 and 1,165 after it. In the last run, they were 125 to 2,760 rows, in all 29 steps, and most of them in the first 30 seconds, see [`engine.csv`](raw/load-test/final/engine.csv). They seem to do less harm while the threads have room, but the problem is not solved.

### The new break point

These steps have batch size 20. The rates were chosen as above. Then the last good rate and the break rate were played until each had three results that count.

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

**800 is the edge.** With every step counted, the first three runs at 800 are a pass and two fails. Then 800 would be the break point, and the published speed would be 400, because nothing between 400 and 800 was played. Section 6.4 of the specification keeps a change only if the break point moves by more than 10%. It moves from 400 to 1,000, or to 800 when every step counts. So the change stays in both cases.

All failed requests at 1,000 and above got the reply `503`. The service refuses new orders when 20,000 commands wait. In the disturbed steps 1 and 33, 22 and 20 requests got the reply `500 INTERNAL_ERROR`, because no connection to the database was free for 3 seconds. In both, an engine thread got none either. Its partition went on by itself after 2 and 3 seconds, and the audit was clean.

### Why 1,000 fails

**Most likely, the connections are used up.** The service has at most 20 connections to PostgreSQL, and the requests and the engine share them. The six counted steps show it:

| | Steps at 800 | Steps at 1,000 |
| --- | --- | --- |
| Threads that waited for a free connection, on average | 10 to 34 | 146 to 170 |
| Time until a thread got a connection, on average | 8 to 28 ms | 114 to 126 ms |
| Time of one transaction of the engine, with the wait for a connection | 29 to 43 ms | 118 to 144 ms |
| Commands in one transaction | 6.5 to 9.4 | 19.7 to 19.8 |
| Commands settled in a second, on average | 822 to 830 | 527 to 639 |

At 1,000, an engine thread waits for a connection most of the time, because the requests hold nearly all of them. So the exchange settles **fewer** commands than at 800, although more come. In the first 30 seconds, it settled only 301 to 481 a second, while 1,007 to 1,141 came. The batches are full at 20, so a larger batch alone is no sure help. Step 34, the one at 800 that failed, failed in the same way, but only for a short time.

The CPUs can be a part of it, because busy CPUs make every transaction longer. The virtual machine used 3.2 to 3.4 of its 4 CPUs at both rates. Already at 800, at least one program there waited for a CPU in 70% to 72% of the time, and the Mac was 84% to 85% busy. What was used up first was not measured.

### What the change cost

- **Replies.** At 400, the reply p99 went down. At 350, it was higher after the change in all three pairs: 16, 84 and 34 ms instead of 15, 21 and 18. There were also more slow seconds, with a mean above 12 ms: 0, 18 and 4 instead of 1, 1 and 1. Other programs are the likely reason for most of it, but not for all. These six steps cannot prove that the change costs nothing at 350. The seconds are in [`requests-at-350.csv`](raw/load-test/batch-20/requests-at-350.csv).
- **Errors reach further.** An error takes back up to 20 commands instead of one. Then all of them are settled again.
- **Longer locks.** With batches, the rows of balances should stay locked longer. This was expected, but never measured.
- **Crashes.** A crash can now hit a whole batch in each partition, so up to 80 commands instead of 4. The full crash drill was played again with batches of 20: 210 rounds, and all of them were green, see the [page of the crash drill](crash-drill.md#played-again-with-batches-of-20-and-newer-libraries).

The files are in [`raw/load-test/batch-20`](raw/load-test/batch-20). [`steps.csv`](raw/load-test/batch-20/steps.csv) has all 38 steps, and each file says how it was made.

## What is not known

- **Which peak passes.** 500 already fails, and the trial with 200 does not count.
- **Why 800 went better in the last run.** It passed three times out of three. Before, it was two out of four. The libraries are newer, but the Mac was also used by other programs in another way. Nothing was played to separate the two.
- **The exact limit.** Before the change it is close to 400: all 8 steps at 350 passed, but also 2 of 18 at 400, with the disturbed steps and the reviews. After the change it is between 800 and 1,000. For `hot` it is between 700 and 800. No rate between them was played.
- **How much a result can change.** Near the limit, equal steps differ a lot. Before the change, the wait p99 at 400 was 617 to 7,743 ms, without the disturbed steps and with those of the [reviews](raw/load-test/review-steps.csv). After the change, it was 587, 3,295 and 695 ms at 800. In the last run, 800 had 348, 425 and 545 ms.
- **Whether 400 also fails without the slow reads.** In the comparison, all nine steps at 400 before the change failed, but each of them had slow reads or busy other programs when its queue began. [`others-at-400.csv`](raw/load-test/batch-20/others-at-400.csv) shows both for every two seconds.
- **Why the engine still reads the whole table of orders.** Nobody has looked at these reads again.
- **Whether more connections, or some only for the engine, move the break point.** This would be the next change to try, also for `burst`.
- **What a busy Mac does to 800.** In the disturbed step 33 around the change, other programs used 1.91 CPUs, and 800 failed with 16,520 orders waiting. So it seems that 800 needs the computer almost for itself.
- **What another batch size does.** Only 1 and 20 were measured.
- **A long time.** Each rate was measured for one minute, not for hours.

## Limits

- **One small computer.** k6, the service, PostgreSQL and Kafka share it. The numbers show the shape of the problem, not the speed of a server. How a server compares was not measured. The reason why 400 failed was also found only here.
- **The disk.** PostgreSQL runs in a small virtual machine on a Mac. Its disk writes are less strict than on a server: a commit does not wait until the data is on the SSD for good, and that takes less time.
- **One thread for each symbol.** One symbol can never be faster than one thread. In `hot`, this thread settled at most 632 commands a second.
- **A kill is not a power cut.** The crash drill stops processes with `kill -9`. The operating system still writes what PostgreSQL gave to it.
- **One PostgreSQL server without a copy.** If its disk is lost, the exchange is lost.
- **One Kafka broker.** Lost messages are sent again from the database, not from a second broker.
- **No login.** Who reaches the ports can also make deposits and write messages to Kafka, and the engine trusts these messages.
- **An old version of Spring Boot.** Free support for Spring Boot 3.5 ended on 2026-06-30. Version 3.5.16 stays here to keep the chosen parts. A public service should move to Spring Boot 4.
- **No memory left.** When Java has no memory left (`OutOfMemoryError`) in an engine thread, and this happens outside a batch, all four engine threads stop. The health check then says `DOWN` until somebody starts the service again. No order is lost: after the restart, the engine goes on in the right order.

## How to repeat it

You need Java 17, k6, jq, a running Docker, and the free ports 8080, 15432 and 19092. A step takes about two minutes.

`run.sh` always plays the last commit. To measure the service of this page, make a clone of the repository and check out the commit of the step there. The script also adds a line to `raw/load.csv`.

```bash
./load/run.sh spread 400   # or hot, or burst

# similar orders as in this step of run 1, with the seed from its file
SEED=1798523228 ./load/run.sh spread 400
```

The **seed** is the number from which k6 makes its random orders. Two steps with the same seed are similar, but not the same, because the replies do not come equally fast.

For each step there is a file with its seed and all its numbers, for example [`run-1-03-spread-400.txt`](raw/load-test/run-1-03-spread-400.txt) for the third step of run 1.
