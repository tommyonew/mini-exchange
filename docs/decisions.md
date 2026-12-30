# Three decisions and what they cost

Mini Exchange stores an order in PostgreSQL and answers the client. Then the **engine** matches it with other orders. This page is about three choices on that way. Only the chosen options were built and measured, not the alternatives.

- **Batch:** up to 20 commands (orders and cancels) that the engine stores in one transaction.
- **Partition:** two of the eight symbols, with one engine thread.

The numbers come from the [load test](results/load-test.md) and the [crash drill](results/crash-drill.md), both on one small computer.

## D1: Kafka between the intake and the engine

**Question.** How do commands reach the engine?

**Choice.** Through Kafka. Each command is stored in an outbox table before the client gets its answer. Then a timer sends it to Kafka.

**Reason.** Kafka brings three things: order inside a partition, delivery until the engine confirms, and the hand-over of a partition when a service stops. With a table as the queue, we would have to write all three.

**Cost.**

- **Waiting time.** At 400 orders per second, 99% were matched within [33 ms](results/raw/load-test/final/engine.csv) after their commit. The timer alone waits up to 10 ms of that.
- **A second server that can fail.** When Kafka was off for 10 seconds, the engine stood still for [22 to 24 seconds](results/raw/crash-drill/batches-of-20/full-mode/P1-to-P3/reports). New orders were still accepted.
- **Work that Kafka does not do.** A command can come twice, so the engine keeps the id of each processed one. An old engine can go on after a hand-over, so each batch starts with a check. And Spring Kafka would skip a batch that keeps failing, so that had to be changed.

**What would change it.** The engine must go on within 5 seconds when Kafka dies.

## D2: One transaction for a trade and its money

**Question.** When do the cash and shares of a trade move?

**Choice.** In the transaction that stores the match, not in a later step.

**Reason.** After a crash, a trade and its money are both there or both missing. Nothing has to be repaired.

**Cost.** The engine waits for five more SQL statements in each transaction. At 400 orders per second and with one command in each batch, they took [24% to 32%](results/raw/load-test/bottleneck/engine-sessions.csv) of its time in transactions. The commit took only 3% to 8%. This was not measured again with batches of 20.

**What would change it.** The balances move to another database, or these statements take more than half of the time of a thread that is too slow.

## D3: One thread for each symbol

**Question.** Who may match a symbol?

**Choice.** One thread, with the open orders (the book) in memory. The other option was any thread, with row locks in SQL.

**Reason.** The thread finds the best order without locks and without a trip to the database.

**Cost.**

- **A busy symbol has a limit.** With 80% of 800 orders per second for one symbol, its partition got 734 commands per second, and its thread settled only [632](results/raw/load-test/final/partitions.csv). The other three threads had room, but they cannot help.
- **The book must be built again after a restart.** This took [4 to 69 ms](results/raw/load-test/final/books-built-again.csv) for each partition, with at most 80 open orders.

**What would change it.** One symbol needs more than about 630 commands per second for a minute on this computer.
