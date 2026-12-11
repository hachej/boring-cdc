# Independent captures control

Run result **pass**.

PostgreSQL seeded 4096 orders with 3072-byte items.

The measured baseline and archive footprint left room for a larger common workload. The outage and expiry cases add their own fixed wait.

The sizing probe used 128 orders. Bootstrap took 0.65905 seconds and the slower baseline delivery took 1.208051 seconds. Its fixture took 13.120796 seconds and wrote 959668 archive bytes.

The fixture supplied the ClickHouse generation selector. Archive publication and its checkpoints came from the connector.

Both instances ran Boring CDC with separate PostgreSQL slots and separate journals. The slots share the PostgreSQL WAL files, so the maximum retained-WAL distance describes the combined span.

## Time

| Phase | Seconds |
| --- | --- |
| Archive control archive baseline delivery | 8.861805 |
| Archive control bootstrap | 5.251934 |
| Fixture wall time | 79.179557 |
| Mutation delivery after terminal commit archive | 0.672271 |
| Mutation delivery after terminal commit clickhouse | 0.782604 |
| Primary bootstrap | 5.230649 |
| Primary clickhouse baseline delivery | 7.828034 |

## Correctness

| Read | Rows | Missing keys | Extra keys | Wrong rows | Duplicates |
| --- | --- | --- | --- | --- | --- |
| Baseline ClickHouse | 4096 | 0 | 0 | 0 | 0 |
| Baseline archive | 4096 | 0 | 0 | 0 | 0 |
| Final ClickHouse | 4096 | 0 | 0 | 0 | 0 |
| Final archive | 4096 | 0 | 0 | 0 | 0 |

## Source

| Phase | Logical slots | Maximum retained WAL bytes | Decoded transactions | Decoded bytes |
| --- | --- | --- | --- | --- |
| Baseline | 2 | 56 | 15 | 2430 |
| Final | 2 | 920 | 107 | 1270850 |
| Terminal workload | 2 | 1648176 | 95 | 1269026 |

Across all slots, the workload interval added 80 decoded transactions and 1266596 decoded bytes in PostgreSQL's slot counters.

## ClickHouse physical history

| Read | Rows | Unique events | Duplicate events |
| --- | --- | --- | --- |
| Baseline | 4096 | 4096 | 0 |
| Final | 7553 | 7553 | 0 |

## Local bytes

| Measurement | Bytes |
| --- | --- |
| ClickHouse history in active parts | 18740295 |
| PostgreSQL orders relation | 18726912 |
| archive SQLite files | 66990648 |
| archive archive files | 24384469 |
| archive retained journal payload | 5243064 |
| serving SQLite files | 70541896 |
| serving archive files | 0 |
| serving retained journal payload | 5244802 |
