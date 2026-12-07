# ClickHouse destination evidence

Run result **pass**.

The test made the generation live through a fixture selector because the product has no promotion controller yet.

Both controls are synthetic test fixtures. Estuary was outside this experiment. C-full models an upstream fill. C-naive models the obvious way of writing a patch as a replacement row. S1 is a stale-read diagnostic.

PostgreSQL recorded 512 seeded orders with 3072-byte items.

ClickHouse checkpointed 9 mutation transactions with 278 events.

The fixture config allows 4294967296 bytes for concurrent backfill and 12884901888 bytes for total connector state. The preflight records free space for the Docker and journal volumes.

Bootstrap reached a complete anchor in 1.09695 seconds.

Baseline delivery took 1.432708 seconds after that anchor.

The last mutation reached durable capture 4.736964 seconds after the first mutation submission. The destination checkpoint reached it after 5.072729 seconds. The fixture waited for each checkpoint before submitting the next transaction.

Waiting for PostgreSQL commits took 0.8584 seconds in total. Waiting for durable capture took 0.968915 seconds after those commits. Waiting for ClickHouse delivery took another 3.245121 seconds.

The full S3 scan with Python decoding took 0.330082 seconds during preflight.

History contained 242 unchanged-TOAST cells.

Correctness compares keyed rows with PostgreSQL. Wrong values count rows per key, so duplicates can contribute. S0 reports raw canonical scan latency only.

S3 timing uses a fixture SQL projection of the canonical query. Python decoding supplies an independent correctness check.

Timings record the first observed query and the median of the warm repeats in randomized order when all repeats qualified. Each server query profile is keyed by its log comment. Merge-time measurements require timestamped overlap on the queried table. The fixture runs one query and one table merge at a time.

The target wall-time projection is 16875 seconds. It scales phase rates from this probe and leaves the generated view and large-part readback costs to the article-scale run.

| Moment | Style | Rows | Duplicate rows | Deleted rows | Wrong non-TOAST | Wrong items |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| M1 | S0 | latency only | — | — | — | — |
| M1 | S1 | 769 | 246 | 21 | 243 | 16 |
| M1 | S2 | 502 | 0 | 0 | 0 | 0 |
| M1 | S2n | 502 | 0 | 0 | 0 | 78 |
| M1 | S3 | 502 | 0 | 0 | 0 | 0 |
| M2 | S0 | unobserved | — | — | — | — |
| M2 | S1 | unobserved | — | — | — | — |
| M2 | S2 | unobserved | — | — | — | — |
| M2 | S2n | unobserved | — | — | — | — |
| M2 | S3 | 502 | 0 | 0 | 0 | 0 |
| M3 | S0 | latency only | — | — | — | — |
| M3 | S1 | 502 | 0 | 0 | 0 | 0 |
| M3 | S2 | 502 | 0 | 0 | 0 | 0 |
| M3 | S2n | 502 | 0 | 0 | 0 | 78 |
| M3 | S3 | 502 | 0 | 0 | 0 | 0 |

| Style | Peak ClickHouse query memory bytes |
| --- | ---: |
| S0 | 29482263 |
| S1 | 13428014 |
| S2 | 18694394 |
| S2n | 19262171 |
| S3 | 31940013 |

| Delivery phase | Observed rows or events per second |
| --- | ---: |
| Bootstrap rows | 466.749 |
| Baseline delivery rows | 357.365 |
| Serial mutation delivery events | 54.803 |
| Mutation delivery wait events | 85.667 |

| Target phase | Projected seconds |
| --- | ---: |
| Baseline compaction | 42 |
| Baseline delivery | 560 |
| Benchmark and query verification | 9911 |
| Bootstrap | 428 |
| Control replay | 504 |
| Mutation delivery | 2500 |
| Other fixture work | 2604 |
| PostgreSQL seed | 197 |
| Python canonical verification | 129 |
