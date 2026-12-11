# Baseline fan-out

Run result **pass**.

PostgreSQL seeded 4096 orders with 3072-byte items.

The measured baseline and archive footprint left room for a larger common workload. The outage and expiry cases add their own fixed wait.

The sizing probe used 128 orders. Bootstrap took 0.65905 seconds and the slower baseline delivery took 1.208051 seconds. Its fixture took 13.120796 seconds and wrote 959668 archive bytes.

The fixture supplied the ClickHouse generation selector. Archive publication and its checkpoints came from the connector.

## Time

| Phase | Seconds |
| --- | --- |
| Fixture wall time | 64.219856 |
| Mutation delivery after terminal commit archive | 1.154732 |
| Mutation delivery after terminal commit clickhouse | 0.976331 |
| Primary archive baseline delivery | 9.285191 |
| Primary bootstrap | 5.293801 |
| Primary clickhouse baseline delivery | 7.829974 |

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
| Baseline | 1 | 56 | 3 | 506 |
| Final | 1 | 488 | 40 | 633348 |
| Terminal workload | 1 | 1647744 | 37 | 632892 |

Across all slots, the workload interval added 34 decoded transactions and 632386 decoded bytes in PostgreSQL's slot counters.

## ClickHouse physical history

| Read | Rows | Unique events | Duplicate events |
| --- | --- | --- | --- |
| Baseline | 4096 | 4096 | 0 |
| Final | 7553 | 7553 | 0 |

## Local bytes

| Measurement | Bytes |
| --- | --- |
| ClickHouse history in active parts | 18739828 |
| PostgreSQL orders relation | 18726912 |
| shared SQLite files | 66726968 |
| shared archive files | 24361043 |
| shared retained journal payload | 5236116 |
