# Baseline fan-out

Run result **pass**.

PostgreSQL seeded 1 orders with 3072-byte items.

One retained snapshot row followed by one status-only update.

The fixture supplied the ClickHouse generation selector. Archive publication and its checkpoints came from the connector.

## Time

| Phase | Seconds |
| --- | --- |
| Fixture wall time | 12.584915 |
| Mutation delivery after terminal commit archive | 0.243169 |
| Mutation delivery after terminal commit clickhouse | 0.430822 |
| Primary archive baseline delivery | 0.480446 |
| Primary bootstrap | 0.623946 |
| Primary clickhouse baseline delivery | 1.0928 |

## Correctness

| Read | Rows | Missing keys | Extra keys | Wrong rows | Duplicates |
| --- | --- | --- | --- | --- | --- |
| Baseline ClickHouse | 1 | 0 | 0 | 0 | 0 |
| Baseline archive | 1 | 0 | 0 | 0 | 0 |
| Final ClickHouse | 1 | 0 | 0 | 0 | 0 |
| Final archive | 1 | 0 | 0 | 0 | 0 |

## Source

| Phase | Logical slots | Maximum retained WAL bytes | Decoded transactions | Decoded bytes |
| --- | --- | --- | --- | --- |
| Baseline | 1 | 504 | 1 | 202 |
| Final | 1 | 728 | 2 | 380 |
| Terminal workload | 1 | 728 | 2 | 380 |

## Local bytes

| Measurement | Bytes |
| --- | --- |
| ClickHouse history in active parts | 9389 |
| PostgreSQL orders relation | 49152 |
| shared SQLite files | 2237184 |
| shared archive files | 10101 |
| shared retained journal payload | 1791 |
