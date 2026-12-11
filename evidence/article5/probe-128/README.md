# Baseline fan-out

Run result **pass**.

PostgreSQL seeded 128 orders with 3072-byte items.

Small probe with complete workload coverage to size the scenario runs.

The fixture supplied the ClickHouse generation selector. Archive publication and its checkpoints came from the connector.

## Time

| Phase | Seconds |
| --- | --- |
| Fixture wall time | 13.120796 |
| Mutation delivery after terminal commit archive | 0.715337 |
| Mutation delivery after terminal commit clickhouse | 1.632833 |
| Primary archive baseline delivery | 0.58946 |
| Primary bootstrap | 0.65905 |
| Primary clickhouse baseline delivery | 1.208051 |

## Correctness

| Read | Rows | Missing keys | Extra keys | Wrong rows | Duplicates |
| --- | --- | --- | --- | --- | --- |
| Baseline ClickHouse | 128 | 0 | 0 | 0 | 0 |
| Baseline archive | 128 | 0 | 0 | 0 | 0 |
| Final ClickHouse | 128 | 0 | 0 | 0 | 0 |
| Final archive | 128 | 0 | 0 | 0 | 0 |

## Source

| Phase | Logical slots | Maximum retained WAL bytes | Decoded transactions | Decoded bytes |
| --- | --- | --- | --- | --- |
| Baseline | 1 | 504 | 1 | 202 |
| Final | 1 | 109120 | 9 | 26564 |
| Terminal workload | 1 | 109120 | 9 | 26564 |

Across all slots, the workload interval added 8 decoded transactions and 26362 decoded bytes in PostgreSQL's slot counters.

## ClickHouse physical history

| Read | Rows | Unique events | Duplicate events |
| --- | --- | --- | --- |
| Baseline | 128 | 128 | 0 |
| Final | 261 | 261 | 0 |

## Local bytes

| Measurement | Bytes |
| --- | --- |
| ClickHouse history in active parts | 654585 |
| PostgreSQL orders relation | 729088 |
| shared SQLite files | 5380744 |
| shared archive files | 959668 |
| shared retained journal payload | 258197 |
