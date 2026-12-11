# Independent destination outages

Run result **pass**.

PostgreSQL seeded 4096 orders with 3072-byte items.

Same sized workload as the baseline. ClickHouse keeps its randomly selected host port across restart.

The sizing probe used 128 orders. Bootstrap took 0.65905 seconds and the slower baseline delivery took 1.208051 seconds. Its fixture took 13.120796 seconds and wrote 959668 archive bytes.

The fixture supplied the ClickHouse generation selector. Archive publication and its checkpoints came from the connector.

## Time

| Phase | Seconds |
| --- | --- |
| Fixture wall time | 126.115602 |
| Mutation delivery after terminal commit archive | 0.609129 |
| Mutation delivery after terminal commit clickhouse | 0.717835 |
| Primary archive baseline delivery | 9.160256 |
| Primary bootstrap | 5.272259 |
| Primary clickhouse baseline delivery | 7.693662 |
| catch-up after outage archive | 0.376359 |
| catch-up after outage clickhouse | 3.925207 |

## Correctness

| Read | Rows | Missing keys | Extra keys | Wrong rows | Duplicates |
| --- | --- | --- | --- | --- | --- |
| After ClickHouse recovery ClickHouse | 4096 | 0 | 0 | 0 | 0 |
| After ClickHouse recovery archive | 4096 | 0 | 0 | 0 | 0 |
| Baseline ClickHouse | 4096 | 0 | 0 | 0 | 0 |
| Baseline archive | 4096 | 0 | 0 | 0 | 0 |
| Final ClickHouse | 4096 | 0 | 0 | 0 | 0 |
| Final archive | 4096 | 0 | 0 | 0 | 0 |

## Source

| Phase | Logical slots | Maximum retained WAL bytes | Decoded transactions | Decoded bytes |
| --- | --- | --- | --- | --- |
| Baseline | 1 | 56 | 3 | 506 |
| Final | 1 | 344 | 56 | 690864 |
| Terminal workload | 1 | 1647744 | 37 | 632892 |

Across all slots, the workload interval added 34 decoded transactions and 632386 decoded bytes in PostgreSQL's slot counters.

## ClickHouse physical history

| Read | Rows | Unique events | Duplicate events |
| --- | --- | --- | --- |
| After ClickHouse recovery | 7681 | 7681 | 0 |
| Baseline | 4096 | 4096 | 0 |
| Final | 7809 | 7809 | 0 |

## Local bytes

| Measurement | Bytes |
| --- | --- |
| ClickHouse history in active parts | 18800329 |
| PostgreSQL orders relation | 18759680 |
| shared SQLite files | 86815704 |
| shared archive files | 25084364 |
| shared retained journal payload | 5558788 |

## Checkpoints during outages

| Outage | Seconds | Head | ClickHouse checkpoint | Archive checkpoint | ClickHouse lag | Archive lag | Slot restart LSN | Retained WAL bytes | Journal bytes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| archive | 0.087623 | 3602 | 3602 | 3602 | 0 | 0 | 0/2948DB8 | 344 | 75510616 |
| archive | 5.09861 | 3731 | 3731 | 3602 | 0 | 129 | 0/2948DB8 | 294240 | 78019696 |
| archive | 10.077573 | 3732 | 3732 | 3602 | 0 | 130 | 0/297C6F8 | 83120 | 79383416 |
| archive | 15.118348 | 3733 | 3733 | 3602 | 0 | 131 | 0/297C6F8 | 83264 | 80796576 |
| archive | 20.081925 | 3734 | 3734 | 3602 | 0 | 132 | 0/297C6F8 | 83408 | 82160296 |
| clickhouse | 0.102287 | 3466 | 3465 | 3466 | 1 | 0 | 0/28FA688 | 56 | 62924208 |
| clickhouse | 5.10207 | 3595 | 3465 | 3595 | 130 | 0 | 0/28FA688 | 30720 | 65482728 |
| clickhouse | 10.094528 | 3596 | 3465 | 3596 | 131 | 0 | 0/28FA688 | 30864 | 66871168 |
| clickhouse | 15.105234 | 3597 | 3465 | 3597 | 132 | 0 | 0/28FA688 | 318216 | 68411856 |
| clickhouse | 20.115525 | 3598 | 3465 | 3598 | 133 | 0 | 0/28FA688 | 318360 | 69787936 |

## Observed operator steps

- docker stop ClickHouse
- docker start ClickHouse
- M5_ARCHIVE_PAUSED
- M5_ARCHIVE_RESUMED
