# Expired replay and recovery

Run result **pass**.

PostgreSQL seeded 4096 orders with 3072-byte items.

The measured baseline and archive footprint left room for a larger common workload. The outage and expiry cases add their own fixed wait.

The sizing probe used 128 orders. Bootstrap took 0.65905 seconds and the slower baseline delivery took 1.208051 seconds. Its fixture took 13.120796 seconds and wrote 959668 archive bytes.

The fixture supplied the ClickHouse generation selector. Archive publication and its checkpoints came from the connector.

The replay window was 30000 ms. The paused archive kept its journal pin until confirmed detach. Retained payload changed from 4699 bytes to 3474 bytes across GC. The attach was refused with code M5_ARCHIVE_REPLAY_WINDOW_EXPIRED. Recovery used a fresh state, logical slot and archive root.

## Time

| Phase | Seconds |
| --- | --- |
| Fixture wall time | 112.037359 |
| Fresh recovery archive baseline delivery | 8.835027 |
| Fresh recovery bootstrap | 5.294028 |
| Mutation delivery after terminal commit archive | 0.646406 |
| Mutation delivery after terminal commit clickhouse | 0.70072 |
| Primary archive baseline delivery | 9.044463 |
| Primary bootstrap | 5.246116 |
| Primary clickhouse baseline delivery | 7.9709 |
| Recovery through new archive baseline | 14.295799 |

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
| Final | 2 | 21568 | 72 | 653882 |
| Terminal workload | 1 | 1647744 | 37 | 632892 |

Across all slots, the workload interval added 34 decoded transactions and 632386 decoded bytes in PostgreSQL's slot counters.

## ClickHouse physical history

| Read | Rows | Unique events | Duplicate events |
| --- | --- | --- | --- |
| Baseline | 4096 | 4096 | 0 |
| Final | 7554 | 7554 | 0 |

## Local bytes

| Measurement | Bytes |
| --- | --- |
| ClickHouse history in active parts | 18742749 |
| PostgreSQL orders relation | 18743296 |
| recovery SQLite files | 30026392 |
| recovery archive files | 13007756 |
| recovery retained journal payload | 6916 |
| shared SQLite files | 84669376 |
| shared archive files | 24354097 |
| shared retained journal payload | 6949 |

## Observed operator steps

- M5_ARCHIVE_PAUSED
- M5_ARCHIVE_DETACHED
