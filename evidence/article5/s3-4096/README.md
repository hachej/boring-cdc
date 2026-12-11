# Late archive attachment

Run result **pass**.

PostgreSQL seeded 4096 orders with 3072-byte items.

The measured baseline and archive footprint left room for a larger common workload. The outage and expiry cases add their own fixed wait.

The sizing probe used 128 orders. Bootstrap took 0.65905 seconds and the slower baseline delivery took 1.208051 seconds. Its fixture took 13.120796 seconds and wrote 959668 archive bytes.

The fixture supplied the ClickHouse generation selector. Archive publication and its checkpoints came from the connector.

Snapshot-query calls were 50 before attachment and 50 after catch-up. The slot, capture epoch, and stored bootstrap proof remained the same.

## Time

| Phase | Seconds |
| --- | --- |
| Fixture wall time | 61.867563 |
| Mutation delivery after terminal commit clickhouse | 0.70841 |
| Primary bootstrap | 5.263434 |
| Primary clickhouse baseline delivery | 7.487606 |
| archive late attachment | 0.116508 |
| archive replay after attachment | 9.477775 |

## Correctness

| Read | Rows | Missing keys | Extra keys | Wrong rows | Duplicates |
| --- | --- | --- | --- | --- | --- |
| Baseline ClickHouse | 4096 | 0 | 0 | 0 | 0 |
| Final ClickHouse | 4096 | 0 | 0 | 0 | 0 |
| Final archive | 4096 | 0 | 0 | 0 | 0 |

## Source

| Phase | Logical slots | Maximum retained WAL bytes | Decoded transactions | Decoded bytes |
| --- | --- | --- | --- | --- |
| Baseline | 1 | 56 | 3 | 506 |
| Final | 1 | 344 | 39 | 633196 |
| Terminal workload | 1 | 946016 | 34 | 632436 |

Across all slots, the workload interval added 31 decoded transactions and 631930 decoded bytes in PostgreSQL's slot counters.

## ClickHouse physical history

| Read | Rows | Unique events | Duplicate events |
| --- | --- | --- | --- |
| Baseline | 4096 | 4096 | 0 |
| Final | 7553 | 7553 | 0 |

## Local bytes

| Measurement | Bytes |
| --- | --- |
| ClickHouse history in active parts | 18740249 |
| PostgreSQL orders relation | 18726912 |
| serving SQLite files | 65767008 |
| serving archive files | 24347133 |
| serving retained journal payload | 5235537 |
