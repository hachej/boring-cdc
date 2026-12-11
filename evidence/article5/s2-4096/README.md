# Independent destination outages

Run result **fail**.

PostgreSQL seeded 4096 orders with 3072-byte items.

The measured baseline and archive footprint left room for a larger common workload. The outage and expiry cases add their own fixed wait.

The sizing probe used 128 orders. Bootstrap took 0.65905 seconds and the slower baseline delivery took 1.208051 seconds. Its fixture took 13.120796 seconds and wrote 959668 archive bytes.

The fixture supplied the ClickHouse generation selector. Archive publication and its checkpoints came from the connector.

## Time

| Phase | Seconds |
| --- | --- |
| Fixture wall time | 222.292214 |
| Mutation delivery after terminal commit archive | 0.672921 |
| Mutation delivery after terminal commit clickhouse | 0.845626 |
| Primary archive baseline delivery | 9.095781 |
| Primary bootstrap | 5.219201 |
| Primary clickhouse baseline delivery | 7.758788 |

## Correctness

| Read | Rows | Missing keys | Extra keys | Wrong rows | Duplicates |
| --- | --- | --- | --- | --- | --- |
| Baseline ClickHouse | 4096 | 0 | 0 | 0 | 0 |
| Baseline archive | 4096 | 0 | 0 | 0 | 0 |

## Source

| Phase | Logical slots | Maximum retained WAL bytes | Decoded transactions | Decoded bytes |
| --- | --- | --- | --- | --- |
| Baseline | 1 | 56 | 3 | 506 |
| Terminal workload | 1 | 56 | 37 | 632892 |

Across all slots, the workload interval added 34 decoded transactions and 632386 decoded bytes in PostgreSQL's slot counters.

## ClickHouse physical history

| Read | Rows | Unique events | Duplicate events |
| --- | --- | --- | --- |
| Baseline | 4096 | 4096 | 0 |

## Checkpoints during outages

| Outage | Seconds | Head | ClickHouse checkpoint | Archive checkpoint | ClickHouse lag | Archive lag | Slot restart LSN | Retained WAL bytes | Journal bytes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| clickhouse | 0.083514 | 3466 | 3466 | 3466 | 0 | 0 | 0/28FA688 | 56 | 63105488 |
| clickhouse | 5.112719 | 3595 | 3466 | 3595 | 129 | 0 | 0/28FA688 | 30720 | 65729928 |
| clickhouse | 10.082682 | 3596 | 3466 | 3596 | 130 | 0 | 0/28FA688 | 30864 | 67134848 |
| clickhouse | 15.08844 | 3597 | 3466 | 3597 | 131 | 0 | 0/28FA688 | 318216 | 68626096 |
| clickhouse | 20.084178 | 3598 | 3466 | 3598 | 132 | 0 | 0/28FA688 | 318360 | 70022776 |

## Observed operator steps

- docker stop ClickHouse
- docker start ClickHouse

The run stopped at the clickhouse outage stage.

terminal delivery timed out for ['clickhouse']
