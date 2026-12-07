# ClickHouse destination evidence

Run result **pass**.

The test made the generation live through a fixture selector because the product has no promotion controller yet.

Both controls are synthetic test fixtures. Estuary was outside this experiment. C-full models an upstream fill. C-naive models the obvious way of writing a patch as a replacement row. S1 is a stale-read diagnostic.

PostgreSQL recorded 20000 seeded orders with 3072-byte items.

ClickHouse checkpointed 31 mutation transactions with 13704 events.

The fixture config allows 4294967296 bytes for concurrent backfill and 12884901888 bytes for total connector state. The preflight records free space for the Docker and journal volumes.

The medium probe uses the article mutation proportions to measure delivery rates, parts, and query memory before the generated-view run.

Bootstrap reached a complete anchor in 23.802074 seconds.

Baseline delivery took 33.087879 seconds after that anchor.

The last mutation reached durable capture 44.282765 seconds after the first mutation submission. The destination checkpoint reached it after 44.674416 seconds. The fixture waited for each checkpoint before submitting the next transaction.

Waiting for PostgreSQL commits took 2.933831 seconds in total. Waiting for durable capture took 30.411637 seconds after those commits. Waiting for ClickHouse delivery took another 11.327441 seconds.

The full S3 scan with Python decoding took 7.758269 seconds during preflight.

History contained 12002 unchanged-TOAST cells.

Correctness compares keyed rows with PostgreSQL. Wrong values count rows per key, so duplicates can contribute. S0 reports raw canonical scan latency only.

S3 timing uses a fixture SQL projection of the canonical query. Python decoding supplies an independent correctness check.

Timings record the first observed query and the median of 5 warm repeats in randomized order when all repeats qualified. Each server query profile is keyed by its log comment. Merge-time measurements require timestamped overlap on the queried table. The fixture runs one query and one table merge at a time.

The target wall-time projection is 5644 seconds. It scales phase rates from this probe and leaves the generated view and large-part readback costs to the article-scale run.

| Moment | Style | Rows | Duplicate rows | Deleted rows | Wrong non-TOAST | Wrong items |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| M1 | S0 | latency only | — | — | — | — |
| M1 | S1 | 32703 | 12202 | 1001 | 12003 | 800 |
| M1 | S2 | 19500 | 0 | 0 | 0 | 0 |
| M1 | S2n | 19500 | 0 | 0 | 0 | 3802 |
| M1 | S3 | 19500 | 0 | 0 | 0 | 0 |
| M2 | S0 | unobserved | — | — | — | — |
| M2 | S1 | 32703 | 12202 | 1001 | 12003 | 800 |
| M2 | S2 | unobserved | — | — | — | — |
| M2 | S2n | 19500 | 0 | 0 | 0 | 3802 |
| M2 | S3 | 19500 | 0 | 0 | 0 | 0 |
| M3 | S0 | latency only | — | — | — | — |
| M3 | S1 | 19500 | 0 | 0 | 0 | 0 |
| M3 | S2 | 19500 | 0 | 0 | 0 | 0 |
| M3 | S2n | 19500 | 0 | 0 | 0 | 3802 |
| M3 | S3 | 19500 | 0 | 0 | 0 | 0 |

| Style | Peak ClickHouse query memory bytes |
| --- | ---: |
| S0 | 940723021 |
| S1 | 168077093 |
| S2 | 178753680 |
| S2n | 155574471 |
| S3 | 869584916 |

| Delivery phase | Observed rows or events per second |
| --- | ---: |
| Bootstrap rows | 840.263 |
| Baseline delivery rows | 604.451 |
| Serial mutation delivery events | 306.753 |
| Mutation delivery wait events | 1209.805 |

| Target phase | Projected seconds |
| --- | ---: |
| Baseline compaction | 8 |
| Baseline delivery | 331 |
| Benchmark and query verification | 4219 |
| Bootstrap | 238 |
| Control replay | 201 |
| Mutation delivery | 447 |
| Other fixture work | 68 |
| PostgreSQL seed | 54 |
| Python canonical verification | 78 |
