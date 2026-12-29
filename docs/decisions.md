# Three decisions and what they cost

Mini Exchange is a small stock exchange in Java. It stores an order in PostgreSQL and answers the client. Then the **engine** matches the order with others. The other options were never measured.

- **Batch:** the commands (orders and cancels) that the engine stores in one transaction, at most 20.
- **Partition:** two of the eight symbols, with one engine thread.
- **Load:** the [last run](results/load-test.md#the-last-run) with such batches, if not said otherwise. 60 seconds at a fixed rate, on one small computer.
- **Crash drill:** [with such batches](results/crash-drill.md#played-again-with-batches-of-20-and-newer-libraries). Eight clients send orders at no fixed rate, and something is killed.

## D1: Kafka

- **Question:** How do commands reach the engine?
- **Choice:** Through Kafka, a system for messages. Before the client gets its answer, an outbox table stores the command.
- **Reason:** Kafka brings three things ready-made: order inside a partition, delivery again until the engine confirms, and the hand-over of a partition when a service stops. A table could do this too, but we would have to write and test it.
- **Cost:** In one step at 400 evenly spread orders per second, 99% were matched within [33 ms](results/raw/load-test/final/engine.csv) after their commit. The outbox timer alone waits up to 10 ms. At 800, with a busy engine, up to 520 ms. No command came twice. In the ten [K6 rounds](results/raw/crash-drill/batches-of-20/full-mode/K1-to-K7/reports), the outbox was slowed down to fill the batches, and the service died before it confirmed one. Then 3 to 40 commands came twice, at most 20 from this batch. In the ten [P2 rounds](results/raw/crash-drill/batches-of-20/full-mode/P1-to-P3/reports), Kafka was off for 10 seconds and needed 12 to 13 to start. The engine stood still for 22 to 24 seconds, but clients could still send orders.
- **What would change it:** The engine must go on within 5 seconds when Kafka dies.

## D2: One transaction

- **Question:** When do the cash and shares of a trade move?
- **Choice:** In the transaction that stores the match, not in a later step.
- **Reason:** After a crash, a trade and its money are both there or both missing.
- **Cost:** For a trade, the engine waits for five more statements. In an [older run](results/raw/load-test/bottleneck/engine-sessions.csv) with batches of 1, at 400 orders per second, they took 24% to 32% of the engine's time in transactions. The commit took 3% to 8%. In the last run, at 800, the commit took [4.3% to 5.0%](results/raw/load-test/final/engine.csv). We expect about 40% for the five statements there, from the trips to PostgreSQL in the [run before](results/raw/load-test/batch-20/engine.csv).
- **What would change it:** Cash and shares move to another database. Or a thread is too slow, and these statements take the largest part of its time.

## D3: One thread for each symbol

- **Question:** Who may match a symbol?
- **Choice:** One thread, with the open orders (the book) in memory, not any thread with row locks in SQL.
- **Reason:** The thread finds the best order without asking the database. The same commands always give the same trades.
- **Cost:** With 80% for one symbol, [800 orders per second](results/raw/load-test/final/steps.csv) were too many. Its thread was full and settled [632 of 734 commands](results/raw/load-test/final/partitions.csv) per second, on average. Evenly spread, 1,000 were too many, most likely for another reason: the database connections. After a peak, threads were [faster](results/raw/load-test/final/burst-seconds.csv) for a moment. After a restart of the service, building a book took [4 to 69 ms](results/raw/load-test/final/books-built-again.csv), for at most 80 orders.
- **What would change it:** On this computer, one symbol needs more than 632 commands per second for a minute.
