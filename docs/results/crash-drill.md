# Crash drill: results

**The question.** Does the exchange lose an order, double an order or get a balance wrong when a part of it dies in the middle of the work?

**The answer.** No, not in any of 210 rounds. In each round, the service, PostgreSQL or Kafka was killed, was paused or lost its data while orders were flowing. After that, every check was clean. The drill can also fail: a script removed six protections, one at a time, and each time the drill turned red.

This page belongs to section 6.3 of [`the specification`](../../the specification). All results come from the files in [`raw/crash-drill`](raw/crash-drill).

## What one round does

1. Start with an empty database and an empty Kafka. Give 20 accounts cash and shares.
2. Eight clients send orders and cancels. When a client gets no reply, it sends the same order again.
3. Something fails, see the table below.
4. The part that failed starts again. The clients go on for a short time and then stop. The exchange must finish all orders that wait, within 60 seconds.
5. Check everything:
   - The **audit** runs ten queries. For example, all money and all shares must add up, and each order must fit its trades.
   - The **journal check** compares the database with what the clients were told. For example, every order that was confirmed must be there.
   - The **replay** gives all orders to a new matching engine. It must make the same trades.

A round is red when step 4 takes too long, when a check finds anything, or when the failure did not hit any work. It is also red when it had too little work: fewer than 100 confirmed orders, 50 trades or 5 cancels that worked.

## Where and when

| What | Value |
| --- | --- |
| Date | 2026-12-28 |
| Commit | `a016ba4ae6182cbfd01ae6c58fc6735733dfc04f`, the same for all runs |
| Computer | Mac mini, Apple M1, 8 cores, 8 GB memory, macOS 26.6.2 |
| Virtual machine for Docker | Colima 0.10.3 with 4 CPUs and 3 GB memory. That is less than `the plan` asks for, because this Mac is too small for more. |
| Java | OpenJDK 17.0.21.1. The service and the drill run directly on the Mac. |
| PostgreSQL | 16.16 in Docker, with `fsync` and `synchronous_commit` on |
| Kafka | 3.9.2 in Docker, one broker |

## Results

| Drill | What happens | Rounds | Red rounds | Orders confirmed | Trades | Longest wait |
| --- | --- | --- | --- | --- | --- | --- |
| K1 | The service dies while it stores an order, before the commit | 10 | 0 | 14,607 | 10,015 | 2.3 s |
| K2 | The service dies after it has stored an order, before it answers the client | 10 | 0 | 13,626 | 9,161 | 1.9 s |
| K3 | The service dies after it has sent commands to Kafka, before it has noted that | 10 | 0 | 13,337 | 9,042 | 1.9 s |
| K4 | The service dies in the middle of a trade: the trade is written, the money has not moved | 10 | 0 | 12,795 | 8,513 | 1.9 s |
| K5 | The service dies when the result of an order is written, but not committed | 10 | 0 | 13,168 | 8,859 | 1.8 s |
| K6 | The service dies after it has stored the result of an order, before Kafka knows that | 10 | 0 | 13,216 | 8,887 | 2.0 s |
| K7 | The service dies while it builds the order book after a restart | 10 | 0 | 8,909 | 5,920 | 1.3 s |
| R | `kill -9` on the service at a random moment | 100 | 0 | 108,114 | 71,666 | 3.1 s |
| P1 | `kill -9` on PostgreSQL during traffic, a new start after 3 seconds | 10 | 0 | 17,681 | 12,225 | 3.3 s |
| P2 | `kill -9` on Kafka during traffic, a new start after 10 seconds | 10 | 0 | 20,261 | 14,133 | 4.2 s |
| P3 | The service is killed, all data of Kafka is deleted, and both start again | 10 | 0 | 10,453 | 6,794 | 10.1 s |
| P4 | The service stands still for at least 20 seconds, a second one takes over, and then the first one wakes up | 10 | 0 | 36,457 | 25,919 | 5.3 s |
| All | | 210 | 0 | 282,624 | 191,134 | |

“Longest wait” is the longest time, over all rounds of the drill, from the last request of the clients until no order waited any more. The limit is 60 seconds. P3 takes longest because of a setting of the drill, see [Limits](#limits).

No round ended early. Source: the `count.txt` of each folder in [`raw/crash-drill/full-mode`](raw/crash-drill/full-mode). It adds up the reports of the rounds in the same folder. A small script wrote it for this run, see [The files](#the-files).

The red rounds were counted in three ways: from the reports of the rounds, from the summary that the drill writes, and from the test results of Maven. All three agree.

**In parts.** The full mode is one command. Here it was played in four parts, one after the other, because other projects use the same Mac and wait for their turn. The rounds are the same as in one command, and each of the four kinds of drill starts its own containers in any case. The six protections came after that, in two more runs.

| Run | Start | End | Load at the start | Load at the end |
| --- | --- | --- | --- | --- |
| K1 to K7 | 18:55 | 19:14 | 3.22 | 6.19 |
| R | 19:18 | 19:42 | 3.31 | 6.32 |
| P1 to P3 | 19:43 | 19:57 | 4.14 | 5.38 |
| P4 | 19:59 | 20:05 | 3.34 | 8.04 |
| X1 | 20:08 | 20:20 | 3.70 | 2.80 |
| X2 to X6 | 20:20 | 20:32 | 3.13 | 5.73 |

The load is the average of the last minute, as macOS counts it. This Mac has 8 cores. Source: the `run.txt` of each run.

## Can the drill fail?

A drill that can never fail proves nothing. So a script takes a copy of the project, removes one protection, and plays a drill that needs this protection. The drill must turn red, and with a sign that fits.

| Patch | Protection removed | Drill | Rounds | Red rounds | Red, but not counted | Ended early | Signs found | Signs expected |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| X1 | The check that skips a command which was processed before | R | 10 | 9 | 0 | 0 | not drained | I9, not drained |
| X2 | Trades and money in one transaction. The patch moves the money in a second one. | K4 | 1 | 1 | 0 | 0 | I5, I6, a proof line | I5, I6 |
| X3 | The outbox, the table that keeps each command for Kafka. The patch sends the command without storing it. | K2 | 1 | 1 | 0 | 0 | C4, C5, I9, R1, a proof line | C5 |
| X4 | The check that refuses an old engine | P4 | 5 | 5 | 0 | 0 | C4, I4, I5, I6, I8, I10, R1, a proof line, not drained | I4, I5, R1 |
| X5 | The locked update of balances. The patch reads a balance, computes the new one in Java and writes it. | R | 3 | 3 | 0 | 0 | I2, I5, not drained | I2, I5 |
| X6 | The timer that sends lost commands again | P3 | 1 | 1 | 0 | 0 | a proof line, not drained | C4, not drained |

Source: [`X1/summary.txt`](raw/crash-drill/sabotage/X1/summary.txt) and [`X2-to-X6/summary.txt`](raw/crash-drill/sabotage/X2-to-X6/summary.txt), as the script has written them. One expected sign is enough, but each red round needs one. A red round that proves too little would be in the column “Red, but not counted”.

| Sign | Meaning |
| --- | --- |
| not drained | Orders or cancels still waited after 60 seconds |
| I2 | A balance is not the sum of its ledger lines |
| I4 | An order has another filled quantity than its trades |
| I5 | The money or shares set aside do not fit the open orders |
| I6 | A line in the ledger is missing or too much |
| I8 | A buy order and a sell order wait, although they should have met |
| I9 | The command of an order is missing. Or the state of an order does not fit to whether its command was processed. Or the numbers that an engine gives to its commands have a gap or come twice. |
| I10 | An order is still open, although its cancel was processed |
| C4 | A client was told that its cancel is accepted, but the order is still open |
| C5 | An order was accepted, but never processed. When the limit of 60 seconds is over, this shows as “not drained”. |
| R1 | The replay gives other trades, or another last state of an order, than the database has |
| a proof line | A claim of the drill about the failure did not hold, for example “the order was stored with its command”. That is no error of the drill. |

- **X1 needs luck.** Here, 9 of 10 rounds were red. Do not expect that each time: in earlier runs, clearly fewer rounds were red. Those runs are not stored here. The missing check does harm only when a command comes twice, and that needs a kill at the right moment. So the script plays ten rounds, and one red round is enough.
- **X4** needs some luck too, so it has five rounds. It can turn red only when an old engine is left after the pause.
- **X5** has three rounds, to be safe.
- **X3** counts only when an order was never sent to Kafka. The other signs of X3 come even without a crash. Here, three orders were lost in this way.

## How to repeat it

You need the tools of `the plan`, section 1, a running Docker, and the free ports 8080, 8081, 15432 and 19092.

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
- In K1 to K7, it chooses at which call the service dies, for example at the 135th. For most points, the ten seeds choose calls that lie close together, see [Limits](#limits).

The computer is never equally fast, so two rounds with the same seed are similar, but not the same.

## The files

- `full-mode/` and `sabotage/` have one folder for each run. `run.txt` has the command, the commit, the times and the load.
- Small scripts wrote `count.txt` and `run.txt` for this run. They are not in the repository. All numbers in `count.txt` can be counted again from the other files of the same folder. The load in `run.txt` cannot, because it was measured during the run.
- `reports/` has the report of each round. Its first line says `GREEN` or `RED`, with the drill and the seed. `ok` and `RED` at the start of a line show what was checked.
- `drill-summary.txt` comes from the drill, `failsafe-summary.xml` from Maven, and `summary.txt` from the script of the six protections. For K1 to K7, Maven counts 73 tests: 70 rounds and 3 small tests of the drill itself.
- The logs of the service, the client journals and the copies of the tables are not stored here, because they are big. The reports still name some of them, for example `service-1.log`.

The first command lists the reports of red rounds without a patch. It must print nothing. It does not notice a missing report, so the second one counts all reports. It must print 210.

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

- Ten rounds of a crash point are ten rounds with other orders, but not ten moments spread over the whole traffic. K1 and K2 died at call 708 to 989, K3 at 58 to 64 or 84 to 89, K4 at 133 to 139, K5 and K6 at 358 to 364 or 484 to 489. K7 always died while the third of the four order books was built, never the first, the second or the last one. It was the book of partition 0, 1 or 3, never the one of partition 2. The drill will be improved here. Source: “died at call” in the reports.
- The exchange sends a command again when it had no effect for some time. In the drill that is after 10 seconds, normally after 5 minutes. The 10.1 seconds of P3 come from this setting. With the normal setting, the lost commands would wait at least 5 minutes.
- The replay cannot see any wrong rule of the engine. It uses the same engine, so it repeats the error. The audit sees only some of them, for example a trade at a wrong price. One that no check of the drill sees is a cancel by the engine itself that should not happen: check C7, which looks for cancels that no client asked for, takes it for the rule against trades of an account with itself. The unit tests of the engine look for such errors.
- Drill R kills at a random moment. It finds some errors only by luck, see X1 above.
- The crash points K1 to K7 do not notice when the check of X4 is missing, the one that refuses an old engine. P4 is the drill for it.
- No check looks at the times that are stored with orders and trades.
