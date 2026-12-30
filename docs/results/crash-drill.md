# Crash drill: results

**The question.** Does the exchange lose an order, double an order or get a balance wrong when a part of it dies in the middle of the work?

**The answer.** No, not in any of 280 rounds. In each round, the service, PostgreSQL or Kafka was killed, was paused or lost its data while orders were flowing. After that, every check was clean. The drill can also fail: a script removed six protections, one at a time, and each time the drill turned red.

Later, the engine learned to settle up to 20 commands in one transaction. Then 210 more rounds were played, and all of them were green too, see [Played again](#played-again-with-batches-of-20-and-newer-libraries). All other parts of this page are about the first 280 rounds, with one command in each transaction.

This page belongs to section 6.3 of the specification, which is not part of this repository. All results come from the files in [`raw/crash-drill`](raw/crash-drill).

## What one round does

1. Start with an empty database and an empty Kafka. Give 20 accounts cash and shares.
2. Eight clients send orders and cancels. When a client gets no reply, it sends the same order again.
3. Something fails, see the table below.
4. The part that failed starts again. The clients go on for a short time and then stop. The exchange must finish all orders that wait, within 60 seconds.
5. Check everything:
   - The **audit** runs ten queries. For example, all money and all shares must add up, and each order must fit its trades.
   - The **journal check** compares the database with what the clients were told. For example, every order that was confirmed must be there.
   - The **replay** gives all commands to a new matching engine. It must make the same trades. It also compares each command with its order.

A round is red when step 4 takes too long, when a check finds anything, or when the failure did not hit any work. It is also red when it had too little work: fewer than 100 confirmed orders, 50 trades or 5 cancels that worked.

Two words need an explanation:

- **Partition.** The exchange has eight symbols, in four groups of two. Such a group is a partition. Each partition has its own lane in Kafka and its own engine. The engine keeps an **order book** for each symbol: its open buy and sell orders, in memory.
- **Call.** K1 to K7 are points in the code of the service. The service comes to such a point again and again, for example, in the first runs, to K4 for each order that trades at once. The drill counts how often the service comes to this point, and ends it at that count, for example at the 121st time.

## Where and when

| What | Value |
| --- | --- |
| Date | 2026-12-28. The second run of K1 to K7, X2 and X3 was on 2026-12-29. |
| Commit | `d241faa3513ffbd5d36d15007e78e1ddd0b182a0` for the runs of the first day, `7ce1775243186dbe33ea73029835f01528eaf436` for the second run. The files in `raw` name them `a016ba4` and `55c0cab`, because the runs were made in my private working copy. This repository has the same code. Only the working documents and one test that reads them are left out. Between the two, only the choice of the calls, its test and the documents have changed. The service is the same. |
| Computer | Mac mini, Apple M1, 8 cores, 8 GB memory, macOS 26.6.2 |
| Virtual machine for Docker | Colima 0.10.3 with 4 CPUs and 3 GB memory. That is less than planned, because this Mac is too small for more. |
| Commands in one transaction of the engine | 1 |
| Java | OpenJDK 17.0.21.1. The service and the drill run directly on the Mac. |
| PostgreSQL | 16.16 in Docker, with `fsync` and `synchronous_commit` on |
| Kafka | 3.9.2 in Docker, one broker |

## Results

| Drill | What happens | Rounds | Red rounds | Orders confirmed | Trades | Longest wait |
| --- | --- | --- | --- | --- | --- | --- |
| K1 | The service dies while it stores an order, before the commit | 10 | 0 | 14,797 | 10,180 | 2.2 s |
| K2 | The service dies after it has stored an order, before it answers the client | 10 | 0 | 13,284 | 8,876 | 1.8 s |
| K3 | The service dies after it has sent commands to Kafka, before it has noted that | 10 | 0 | 13,566 | 9,138 | 2.0 s |
| K4 | The service dies in the middle of a trade: the trade is written, the money has not moved | 10 | 0 | 11,757 | 7,792 | 1.6 s |
| K5 | The service dies when the result of an order is written, but not committed | 10 | 0 | 12,707 | 8,478 | 1.8 s |
| K6 | The service dies after it has stored the result of an order, before Kafka knows that | 10 | 0 | 12,452 | 8,312 | 1.8 s |
| K7 | The service dies while it builds the order book after a restart | 10 | 0 | 9,156 | 6,034 | 1.4 s |
| R | `kill -9` on the service at a random moment | 100 | 0 | 108,114 | 71,666 | 3.1 s |
| P1 | `kill -9` on PostgreSQL during traffic, a new start after 3 seconds | 10 | 0 | 17,681 | 12,225 | 3.3 s |
| P2 | `kill -9` on Kafka during traffic, a new start after 10 seconds | 10 | 0 | 20,261 | 14,133 | 4.2 s |
| P3 | The service is killed, all data of Kafka is deleted, and both start again | 10 | 0 | 10,453 | 6,794 | 10.1 s |
| P4 | The service stands still for at least 20 seconds, a second one takes over, and then the first one wakes up | 10 | 0 | 36,457 | 25,919 | 5.3 s |
| All | | 210 | 0 | 280,685 | 189,547 | |

“Longest wait” is the longest time, over all rounds of the drill, from the last request of the clients until no order waited any more. The limit is 60 seconds. P3 takes longest because of a setting of the drill, see [Limits](#limits).

**K1 to K7 were played twice.** The first run had 70 rounds too, and all of them were green. So no red round was replaced. It was played again, because for most points its ten rounds died at calls close together, and K7 always at the third partition. Now the drill spreads the calls:

| Point | Calls of the first run | Calls of the second run |
| --- | --- | --- |
| K1 and K2 | 708, 734, 785, 811, 836, 862, 887, 913, 964, 989 | 636, 672, 694, 730, 788, 824, 847, 883, 941, 977 |
| K3 | 58, 61, 62, 63, 64, 84, 85, 86, 87, 89 | 54, 59, 61, 66, 73, 78, 80, 85, 92, 97 |
| K4 | 133, 134, 135, 136, 136, 137, 137, 138, 139, 139 | 81, 88, 92, 99, 110, 117, 121, 128, 139, 145 |
| K5 and K6 | 358, 361, 362, 363, 364, 484, 485, 486, 487, 489 | 272, 295, 309, 331, 368, 390, 404, 427, 463, 486 |
| K7 | 3, 3, 3, 3, 3, 3, 3, 3, 3, 3 | 1, 1, 1, 2, 2, 3, 3, 3, 4, 4 |

For K7, a call is a partition, because after a restart the service builds the order books of all four partitions again. The number is the place in the order in which they come, not the number of the partition. The table of results has the second run. The first run is in [`full-mode/K1-to-K7`](raw/crash-drill/full-mode/K1-to-K7), the second one in [`full-mode/K1-to-K7-second-run`](raw/crash-drill/full-mode/K1-to-K7-second-run). With both runs, there are 280 rounds without a patch.

No round of any run ended early. Source: the `count.txt` of each folder in [`raw/crash-drill/full-mode`](raw/crash-drill/full-mode). It adds up the reports of the rounds in the same folder, see [The files](#the-files).

The red rounds were counted in three ways: from the reports of the rounds, from the summary that the drill writes, and from the test results of Maven. All three agree.

**In parts.** The full mode is one command. Here it was played in four parts, one after the other, because other projects use the same Mac and wait for their turn. The rounds are the same as in one command, and each of the four kinds of drill starts its own containers in any case. The six protections came after that, in two more runs. The second run came on the next day.

| Run | Day | Start | End | Load at the start | Load at the end |
| --- | --- | --- | --- | --- | --- |
| K1 to K7, first run | 2026-12-28 | 18:55 | 19:14 | 3.22 | 6.19 |
| R | 2026-12-28 | 19:18 | 19:42 | 3.31 | 6.32 |
| P1 to P3 | 2026-12-28 | 19:43 | 19:57 | 4.14 | 5.38 |
| P4 | 2026-12-28 | 19:59 | 20:05 | 3.34 | 8.04 |
| X1 | 2026-12-28 | 20:08 | 20:20 | 3.70 | 2.80 |
| X2 to X6 | 2026-12-28 | 20:20 | 20:32 | 3.13 | 5.73 |
| K1 to K7, second run | 2026-12-29 | 00:38 | 00:57 | 3.85 | 7.06 |
| X2 and X3, second run | 2026-12-29 | 01:13 | 01:14 | 3.26 | 5.76 |

The load is the average of the last minute, as macOS counts it. Source: the `run.txt` of each run.

## Can the drill fail?

A drill that can never fail proves nothing. So a script takes a copy of the project, removes one protection, and plays a drill that needs this protection. The drill must turn red, and with a sign that fits.

| Patch | Protection removed | Drill | Rounds | Red rounds | Red, but not counted | Ended early | Signs found | Signs expected |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| X1 | The check that skips a command which was processed before | R | 10 | 9 | 0 | 0 | not drained | I9, not drained |
| X2 | Trades and money in one transaction. The patch moves the money in a second one. | K4 | 1 | 1 | 0 | 0 | I5, I6, a proof line | I5, I6 |
| X2, second run | the same | K4 | 1 | 1 | 0 | 0 | I5, I6, a proof line | I5, I6 |
| X3 | The outbox, the table that keeps each command for Kafka. The patch sends the command without storing it. | K2 | 1 | 1 | 0 | 0 | C4, C5, I9, R1, a proof line | C5 |
| X3, second run | the same | K2 | 1 | 1 | 0 | 0 | C4, C5, I9, R1, a proof line | C5 |
| X4 | The check that refuses an old engine | P4 | 5 | 5 | 0 | 0 | C4, I4, I5, I6, I8, I10, R1, a proof line, not drained | I4, I5, R1 |
| X5 | The locked update of balances. The patch reads a balance, computes the new one in Java and writes it. | R | 3 | 3 | 0 | 0 | I2, I5, not drained | I2, I5 |
| X6 | The timer that sends lost commands again | P3 | 1 | 1 | 0 | 0 | a proof line, not drained | C4, not drained |

Source: [`X1/summary.txt`](raw/crash-drill/sabotage/X1/summary.txt), [`X2-to-X6/summary.txt`](raw/crash-drill/sabotage/X2-to-X6/summary.txt) and [`X2-X3-second-run/summary.txt`](raw/crash-drill/sabotage/X2-X3-second-run/summary.txt), as the script has written them. X2 and X3 were played again, because their service now dies at another call: X2 at call 121 instead of 135, and X3 at call 847 instead of 785. One expected sign is enough, but each red round needs one. A red round that proves too little would be in the column “Red, but not counted”.

| Sign | Meaning |
| --- | --- |
| not drained | Orders or cancels still waited after 60 seconds |
| I2 | A balance is not the sum of its ledger lines |
| I4 | An order has another filled quantity than its trades |
| I5 | The money or shares set aside do not fit the open orders |
| I6 | A line in the ledger is missing or too much |
| I8 | A buy order and a sell order wait, although they should have met |
| I9 | The command of an order is missing. Or an order looks processed although its command was not, or the other way round. Or the numbers that an engine gives to its commands have a gap or come twice. |
| I10 | An order is still open, although its cancel was processed |
| C4 | A client was told that its cancel is accepted, but the order is still open |
| C5 | An order was accepted, but never processed. When the limit of 60 seconds is over, this shows as “not drained”. |
| R1 | The replay gives other trades, or another last state of an order, than the database has. Or a command does not fit its order. |
| a proof line | A claim of the drill about the failure did not hold, for example “the order was stored with its command”. That is no error of the drill. |

- **X1 needs luck.** Here, 9 of 10 rounds were red. Do not expect that each time: in earlier runs, clearly fewer rounds were red. Those runs are not stored here. The missing check does harm only when a command comes twice, and that needs a kill at the right moment. So the script plays ten rounds, and one red round is enough.
- **X4** needs some luck too, so it has five rounds. It can turn red only when an old engine is left after the pause.
- **X5** has three rounds, to be safe. It also turns red without a kill, because two transactions at the same time are enough. This was seen while the patches were written. No run of it is stored here.
- **X3** counts only when an order was never sent to Kafka. The other signs of X3 come even without a crash. Three orders were lost in this way in the first run, and two in the second one.

## Played again with batches of 20 and newer libraries

**Why.** In the runs above, the engine settled each command in a transaction of its own. Now it settles up to 20 waiting commands of a partition in one transaction, a **batch**, see the [page of the load test](load-test.md). So a crash can now hit many orders at once. Some libraries also got newer versions because of security reports, and three of them take part in every order. So everything was played again.

**The result.** All 210 rounds of the full mode were green. Each of the six patches turned its drill red. Without a patch, the same drills stayed green.

| What | Value |
| --- | --- |
| Date | 2026-12-29 at 23:33 to 2026-12-30 at 00:58 |
| Commit | `3c5cb1e75016fa7eb7fe5b953988edd80b5a377a`, in the files `d88ead7` |
| Libraries | PostgreSQL driver 42.7.15, before 42.7.11. Tomcat 10.1.63, before 10.1.55. Jackson 2.21.10, before 2.21.4. |
| Everything else | As in the table under [Where and when](#where-and-when) |

| Drill | Rounds | Red rounds | Orders confirmed | Trades | Longest wait |
| --- | --- | --- | --- | --- | --- |
| K1 | 10 | 0 | 14,011 | 9,522 | 0.2 s |
| K2 | 10 | 0 | 13,916 | 9,507 | 0.2 s |
| K3 | 10 | 0 | 12,671 | 8,553 | 0.2 s |
| K4 | 10 | 0 | 10,710 | 7,200 | 0.3 s |
| K5 | 10 | 0 | 12,330 | 8,388 | 0.2 s |
| K6 | 10 | 0 | 12,663 | 8,591 | 0.2 s |
| K7 | 10 | 0 | 7,841 | 5,123 | 0.2 s |
| R | 100 | 0 | 106,000 | 71,372 | 0.2 s |
| P1 | 10 | 0 | 14,803 | 10,267 | 0.2 s |
| P2 | 10 | 0 | 18,747 | 13,024 | 1.0 s |
| P3 | 10 | 0 | 10,516 | 6,968 | 10.0 s |
| P4 | 10 | 0 | 60,339 | 43,588 | 0.2 s |
| All | 210 | 0 | 294,547 | 202,103 | |

No round of the full mode ended early. Before the crashes of K4 to K6, the service sent the outbox more slowly than normal, see “What is different from the first runs” below.

| Patch | Drill | Rounds | Red rounds | Ended early | Signs found | Signs expected |
| --- | --- | --- | --- | --- | --- | --- |
| X1 | R | 10 | 5 | 1 | not drained | I9, not drained |
| X2 | K4 | 1 | 1 | 0 | I5, I6, a proof line | I5, I6 |
| X3 | K2 | 1 | 1 | 0 | C5, I9, R1, a proof line | C5 |
| X4 | P4 | 5 | 5 | 0 | C4, I4, I5, I6, I8, I10, R1, a proof line, not drained | I4, I5, R1 |
| X5 | R | 3 | 3 | 0 | I2, I5, not drained | I2, I5 |
| X6 | P3 | 1 | 1 | 0 | a proof line, not drained | C4, not drained |
| none | R, K4, K2, P4, P3 | 18 | 0 | 0 | none | none |

In X1, one more round ended early, the one with seed 7, and the script does not count it. The missing check was the reason there too: after the kill, commands came a second time, and all four partitions stood still. So the round had only 17 trades, too few for a judgement. The [lines of the log](raw/crash-drill/batches-of-20/patches/X1/why-seed7-ended-early.txt) show it.

**What is different from the first runs**

- **A crash hits a batch.** The service now comes to K4 to K6 once for each batch, and no longer once for each command. K4 counts only batches with a trade, and K5 and K6 only batches that settled something. So the drill chooses smaller calls: from 17 to 38 for K4, and from 28 to 58 for K5 and K6. K1, K2, K3 and K7 died at the same calls as in the second run.
- **The outbox is sent more slowly before these crashes.** Normally the service looks for new commands every 10 milliseconds. Then fewer commands wait at the same time, and the batches are smaller. So for K4 to K6, the service that dies looks only every 500 milliseconds. After the restart, the normal value is used again.
- **How big the batches were.** Of the 30 batches that died, 12 were full, and 29 had more than one command:

| Drill | Full batches | Commands in the batch that died, from small to big |
| --- | --- | --- |
| K4 | 3 of 10 | 1, 2, 3, 8, 8, 12, 19, 20, 20, 20 |
| K5 | 2 of 10 | 3, 3, 5, 8, 9, 10, 13, 16, 20, 20 |
| K6 | 7 of 10 | 3, 4, 4, 20, 20, 20, 20, 20, 20, 20 |

- **The orders are settled sooner.** After the end of the traffic, at most 0.3 seconds passed until no order waited any more, except in P2 and P3. In the first runs, it was up to 5.3 seconds, also without these two.
- **P3 still takes 10 seconds**, for the same reason as before. In the slowest round, a cancel was sent before its order came back. The engine skipped it as too early, and the timer sent it again more than 10 seconds later. This time, the [lines of the log](raw/crash-drill/batches-of-20/full-mode/P1-to-P3/last-cancel-of-P3-seed8.txt) show the skip too.

| Run | Start | End | Load at the start | Load at the end |
| --- | --- | --- | --- | --- |
| K1 to K7 | 23:33 | 23:50 | 5.31 | 5.56 |
| R | 23:50 | 00:12 | 5.56 | 6.53 |
| P1 to P3 | 00:12 | 00:25 | 6.53 | 6.32 |
| P4 | 00:25 | 00:31 | 6.32 | 9.05 |
| X1 to X6 | 00:31 | 00:50 | 8.57 | 2.45 |
| Without a patch | 00:50 | 00:58 | 2.45 | 6.86 |

All files of these runs are in [`batches-of-20`](raw/crash-drill/batches-of-20), in the same form as the older ones. [`crashed-batches.txt`](raw/crash-drill/batches-of-20/full-mode/K1-to-K7/crashed-batches.txt) has one line for each crash of K4 to K6. The versions of the libraries are in [`libraries.txt`](raw/crash-drill/batches-of-20/libraries.txt). The older versions are the ones that Spring Boot 3.5.16 brings.

## How to repeat it

You need Java 17, a running Docker, and the free ports 8080, 8081, 15432 and 19092.

```bash
# everything in one command, more than one hour. It also runs all other tests.
./mvnw verify -Pdrill -Ddrill.mode=full

# one part: CrashPointDrill (K1 to K7), RandomKillDrill (R), InfrastructureDrill (P1 to P3) or PausedEngineDrill (P4)
./mvnw -pl exchange-proof -am verify -Pdrill -Ddrill.mode=full -Dit.test=RandomKillDrill \
  -Dfailsafe.failIfNoSpecifiedTests=false -Dtest=NoUnitTest -Dsurefire.failIfNoSpecifiedTests=false -Djacoco.skip=true

# the six protections, or only some of them
exchange-proof/sabotage/run.sh
exchange-proof/sabotage/run.sh X4 X6
```

The new reports appear in `exchange-proof/target/drill/`. Only `run.sh` works in a copy, and says at the end where its reports are.

Round 1 of a drill always uses seed 1, round 2 uses seed 2, and so on. The seed chooses the orders. It also chooses when the failure comes:

- In R and P1 to P4, it chooses a moment in the first 3 seconds of the traffic. The 100 moments of R are spread evenly over this time.
- In K1 to K7, it chooses the call at which the service dies, see [Results](#results). With batches of 20, K4 to K6 have [other calls](#played-again-with-batches-of-20-and-newer-libraries).

The computer is never equally fast, so two rounds with the same seed are similar, but not the same.

## The files

- `full-mode/` and `sabotage/` have one folder for each run. `batches-of-20/` has the later runs. `run.txt` has the command, the commit, the times and the load.
- Small scripts wrote `count.txt` and `run.txt` for these runs. They are not in the repository. All numbers in `count.txt` can be counted again from the other files of the same folder. The load in `run.txt` cannot, because it was measured during the run.
- `reports/` has the report of each round. Its first line says `GREEN` or `RED`, with the drill and the seed. `ok` and `RED` at the start of a line show what was checked.
- `drill-summary.txt` comes from the drill, `failsafe-summary.xml` from Maven, and `summary.txt` from the script of the six protections. For each run of K1 to K7, Maven counts 73 tests: 70 rounds and 3 small tests of the drill itself.
- The logs of the service, the client journals and the copies of the tables are not stored here, because they are big. Only a few lines are, in `last-cancels-of-P3-seed5.txt` and `engines-of-K7.txt`. The reports still name some of them, for example `service-1.log`.

The first command lists the reports of red rounds without a patch. It must print nothing. It does not notice a missing report, so the second one counts all reports. It must print 280, because both runs of K1 to K7 are there. For the later runs, put `batches-of-20/` before `full-mode` in both commands. Then the second one must print 210.

```bash
grep -rL '^GREEN' docs/results/raw/crash-drill/full-mode/*/reports
ls docs/results/raw/crash-drill/full-mode/*/reports/*.txt | wc -l
```

## Limits

**Of the setup**

- `kill -9` stops a process. It is not a power cut. macOS and Linux still write what PostgreSQL has given to them.
- PostgreSQL ran in a small virtual machine on a Mac. Its disk writes are less strict than on a server.
- There is one PostgreSQL server and no copy of it. If its disk is lost, the exchange is lost. No drill tries this.
- There is one Kafka broker. When messages are lost, the exchange sends them again from its own database. No second broker is tested.
- Free support for Spring Boot 3.5 ended on 2026-06-30. The project stays on 3.5.16. A public service should move to Spring Boot 4.
- Other projects may have used the same Mac and the same virtual machine during the runs. That changes the times, not the rules: a round has the same checks on a busy computer.
- Two more limits are about speed: in the load test, everything shares one computer, and one symbol can never be faster than one thread. They belong to the page of the load test.

**Of the drill**

- Ten rounds of a crash point cannot hit every moment. In the second run they were spread evenly, but only over a part of the traffic, so that each round has enough work before and after the crash. The table under [Results](#results) shows where the rounds died. An earlier or a later crash was not tried.
- In K7, four threads build the order books of the four partitions at the same time. So the call does not say how many partitions were ready. At call 1, no partition was ready with seed 2, but the other three were ready with seed 10, see the [lines of the log](raw/crash-drill/full-mode/K1-to-K7-second-run/engines-of-K7.txt). By their number, the second run hit the partitions 0, 1 and 2, but not partition 3. The first run hit 0, 1 and 3. Source: “died at call” in the reports.
- The exchange sends a command again when it had no effect for some time. In the drill that is after 10 seconds, normally after 5 minutes. The 10.1 seconds of P3 come from this setting, and not from lost orders. In that round, all orders came back first. But four cancels had been sent before their orders came back, and the timer had to send them once more, more than 10 seconds later. The [lines of the log](raw/crash-drill/full-mode/P1-to-P3/last-cancels-of-P3-seed5.txt) show this. That the engine skipped these cancels the first time is a conclusion, because it writes no line for that. With the normal setting, the lost commands would wait at least 5 minutes.
- The replay cannot see any wrong rule of the engine. It uses the same engine, so it repeats the error. The audit sees only some of them, for example a trade at a wrong price. One that no check of the drill sees is a cancel by the engine itself that should not happen: check C7, which looks for cancels that no client asked for, takes it for the rule against trades of an account with itself. The unit tests of the engine look for such errors.
- Drill R kills at a random moment. It finds some errors only by luck, see X1 above.
- The crash points K1 to K7 do not notice when the check of X4 is missing, the one that refuses an old engine. P4 is the drill for it.
- No check looks at the times that are stored with orders and trades.
