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
   - The **audit** runs ten queries. For example, all money and all shares must add up, and no order may be missing or processed twice.
   - The **journal check** compares the database with what the clients were told. For example, every order that was confirmed must be there.
   - The **replay** gives all orders to a new matching engine. It must make the same trades.

A round is red when step 4 takes too long, when a check finds anything, or when the failure did not hit any work.

## Where and when

| What | Value |
| --- | --- |
| Date | 2026-12-28 |
| Commit | `a016ba4ae6182cbfd01ae6c58fc6735733dfc04f`, the same for all runs |
| Computer | Mac mini, Apple M1, 8 cores, 8 GB memory, macOS 26.6.2 |
| Virtual machine for Docker | Colima 0.10.3 with 4 CPUs and 3 GB memory. `the plan` says 6 GB, but this Mac is too small for that. |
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

“Longest wait” is the longest time, over all rounds of the drill, from the last request of the clients until no order waited any more. The limit is 60 seconds.

No round ended early. Source: the `count.txt` of each folder in [`raw/crash-drill/full-mode`](raw/crash-drill/full-mode). It adds up the reports of the rounds in the same folder.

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
| not drained | Orders still waited after 60 seconds |
| I2 | A balance is not the sum of its ledger lines |
| I4 | An order has another filled quantity than its trades |
| I5 | The money or shares set aside do not fit the open orders |
| I6 | A line in the ledger is missing or too much |
| I8 | A buy order and a sell order wait, although they should have met |
| I9 | A command is missing, or was processed twice or never |
| I10 | An order is still open after its cancel |
| C4 | A client was told that its cancel is accepted, but the order is still open |
| C5 | An order was accepted, but never processed |
| R1 | The replay makes other trades or other orders than the database has |
| a proof line | The drill's own line about the failure is wrong, for example “the order was stored with its command” |

- **X1 needs luck.** Here, 9 of 10 rounds were red. Do not expect that each time. In the many rounds while the drill was built, only about half were red, as `the plan` says in the card of S28. The missing check does harm only when a command comes twice, and that needs a kill at the right moment. So the script plays ten rounds, and one red round is enough.
- **X4 and X5** need a little luck too, so they have five and three rounds.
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

Round 1 of a drill always uses seed 1, round 2 uses seed 2, and so on. The seed chooses the orders and the moment of the failure. The computer is never equally fast, so two rounds with the same seed are similar, but not the same.

## The files

- `full-mode/` and `sabotage/` have one folder for each run. `run.txt` has the command, the commit, the times and the load.
- `reports/` has the report of each round. Its first line says `GREEN` or `RED`, with the drill and the seed. `ok` and `RED` at the start of a line show what was checked.
- `drill-summary.txt` comes from the drill, `failsafe-summary.xml` from Maven, and `summary.txt` from the script of the six protections. For K1 to K7, Maven counts 73 tests: 70 rounds and 3 small tests of the drill itself.
- The logs of the service, the client journals and the copies of the tables are not stored here, because they are big. The reports still name some of them, for example `service-1.log`.

This command counts the red rounds without a patch again. It must print nothing:

```bash
grep -rL '^GREEN' docs/results/raw/crash-drill/full-mode/*/reports
```

## Limits

**Of the setup**

- `kill -9` stops a process. It is not a power cut. macOS and Linux still write what PostgreSQL has given to them.
- PostgreSQL ran in a small virtual machine on a Mac. Its disk writes are less strict than on a server.
- There is one PostgreSQL server and no copy of it. If its disk is lost, the exchange is lost. No drill tries this.
- There is one Kafka broker. When messages are lost, the exchange sends them again from its own database. No second broker is tested.
- Free support for Spring Boot 3.5 ended on 2026-06-30. The project stays on 3.5.16. A public service should move to Spring Boot 4.
- Other projects may have used the same Mac and the same virtual machine during the runs. That changes the times, not the rules: a round has the same checks on a busy computer.

**Of the drill**

- The exchange sends a command again when it had no effect for some time. In the drill that is after 10 seconds, normally after 5 minutes.
- When the engine itself cancels an order that it should not cancel, no check of the drill sees it. Check C7, which looks for cancels that no client asked for, takes it for the rule against trades of an account with itself. The replay repeats the error, because it uses the same engine. The unit tests of the engine look for such errors.
- Drill R kills at a random moment. It finds some errors only by luck, see X1 above.
- None of the crash points K1 to K7 notices when the check of X4 is missing, the one that refuses an old engine. Only P4 does.
- No check looks at the times that are stored with orders and trades.
