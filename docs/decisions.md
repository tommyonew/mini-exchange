# Three decisions and what they cost

Mini Exchange is a small stock exchange in Java. It stores an order in PostgreSQL and answers the client. Then the **engine** matches the order with others. No other option was built, so nothing here is a comparison.

- **Batch:** the commands (orders and cancels) that the engine stores in one transaction, today up to 20.
- **Partition:** two of the eight symbols, with one engine thread.
- **Load step:** 60 seconds of orders at a fixed rate, on [one small computer](results/load-test.md#where-and-when).
- **Crash drill:** eight clients send orders at no fixed rate, and [something is killed](results/crash-drill.md).

## D1: Kafka

- **Question:** How do commands reach the engine?
- **Choice:** Through Kafka, a system for messages, not through a database table.
- **Reason:** Each command is stored with its order, in a table called outbox, so a crash cannot lose it. Kafka keeps the commands of a partition in order and delivers a batch again until the engine confirms it.
- **Cost:** In load steps with batches of up to 20, 99% of the orders, evenly spread over the symbols, were matched within [33 ms](results/raw/load-test/final/engine.csv) after their commit at 400 orders per second, and within 520 ms at 800, when the engine is busy. No command came [twice](results/raw/load-test/final/engine.csv). In ten crash drills with such batches, the service died just before it confirmed one. Then [3 to 40 commands](results/raw/crash-drill/batches-of-20/full-mode/K1-to-K7/reports) came twice and had to be skipped. In ten others, Kafka was killed and started again 10 seconds later. The engine stood still for [22 to 24 seconds](results/raw/crash-drill/batches-of-20/full-mode/P1-to-P3/reports).
- **What would change it:** At 400 orders per second, 99% must be matched within 10 ms.

## D2: One transaction

- **Question:** When do the cash and shares of a trade move?
- **Choice:** In the transaction that stores the match, not later in a separate step.
- **Reason:** After a crash, a trade and its money are both there or both missing.
- **Cost:** In load steps with batches of up to 20 and 800 evenly spread orders per second, the commit took [4.3% to 5.0%](results/raw/load-test/final/engine.csv) of the engine's time in transactions. That looks cheap, but is only the last step. Before it, the engine waits for five statements that move cash and shares. In load steps with batches of 1 and 400 orders per second, these took [24% to 32%](results/raw/load-test/bottleneck/engine-sessions.csv). With 20, nobody measured them.
- **What would change it:** Cash and shares move to another database. Or, with batches of 20, the five statements take more than half of the time.

## D3: One thread for each symbol

- **Question:** Who may match a symbol?
- **Choice:** One thread, with the open orders (the book) in memory. Not any thread, with row locks in SQL.
- **Reason:** The thread finds the best order without asking the database. The same commands always give the same trades, so a replay can check them.
- **Cost:** In the last load steps with batches of up to 20, the exchange was first too slow at [800 orders per second](results/raw/load-test/final/steps.csv) with 80% for one symbol, and at 1,000 when evenly spread. At 800, the busy thread settled at most [632 of 734 commands](results/raw/load-test/final/partitions.csv) per second. The other three had free time, but could not help. After a restart of the service in crash drills with such batches, building a book took [4 to 69 ms](results/raw/load-test/final/books-built-again.csv), but no book had more than 80 orders.
- **What would change it:** One symbol needs more than 632 commands per second. Or building a book takes more than 1 second.
