# ClickHouse destination evidence

Run result **pass**.

The test made the generation live through a fixture selector because the product has no promotion controller yet.

Both controls are synthetic test fixtures. Estuary was outside this experiment. C-full models an upstream fill. C-naive models the obvious way of writing a patch as a replacement row. S1 is a stale-read diagnostic.

PostgreSQL recorded 512 seeded orders with 3072-byte items.

ClickHouse checkpointed 9 mutation transactions with 278 events.

The fixture config allows 4294967296 bytes for concurrent backfill and 12884901888 bytes for total connector state. The preflight records free space for the Docker and journal volumes.

Bootstrap reached a complete anchor in 1.097726 seconds.

Baseline delivery took 1.423836 seconds after that anchor.

The last mutation reached durable capture 4.299643 seconds after the first mutation submission. The destination checkpoint reached it after 4.640731 seconds. The fixture waited for each checkpoint before submitting the next transaction.

Waiting for PostgreSQL commits took 0.740771 seconds in total. Waiting for durable capture took 0.820655 seconds after those commits. Waiting for ClickHouse delivery took another 3.078959 seconds.

The canonical cross-check took 0.355889 seconds during preflight.

History contained 242 unchanged-TOAST cells.

Correctness compares keyed rows with PostgreSQL. Wrong values count rows per key, so duplicates can contribute. S0 reports raw canonical scan latency only.

S3 timing uses the generated typed view. Python decoding supplies an independent correctness check.

The keys with wrong C-naive items matched the predicted set.

Compare query styles using the median of 5 warm repeats in randomized order when all repeats qualified. Each recorded server query profile is keyed by its log comment.

M2 recorded 3 qualifying scans, and any unobserved M2 timing lacked recorded overlap with an active merge on the queried table.

The target wall-time projection is 17103 seconds. It scales phase rates from this probe and leaves the generated view and large-part readback costs to the article-scale run.

## Correctness by merge phase and query style

| Moment | Style | Rows | Duplicate rows | Deleted rows | Wrong non-TOAST | Wrong items |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| M1 | S0 | latency only | — | — | — | — |
| M1 | S1 | 769 | 246 | 21 | 243 | 16 |
| M1 | S2 | 502 | 0 | 0 | 0 | 0 |
| M1 | S2n | 502 | 0 | 0 | 0 | 78 |
| M1 | S3 | 502 | 0 | 0 | 0 | 0 |
| M2 | S0 | unobserved | — | — | — | — |
| M2 | S1 | 604 | 81 | 21 | 81 | 4 |
| M2 | S2 | unobserved | — | — | — | — |
| M2 | S2n | 502 | 0 | 0 | 0 | 78 |
| M2 | S3 | 502 | 0 | 0 | 0 | 0 |
| M3 | S0 | latency only | — | — | — | — |
| M3 | S1 | 502 | 0 | 0 | 0 | 0 |
| M3 | S2 | 502 | 0 | 0 | 0 | 0 |
| M3 | S2n | 502 | 0 | 0 | 0 | 78 |
| M3 | S3 | 502 | 0 | 0 | 0 | 0 |

## Warm median query latency in seconds

| Moment | Query | S0 | S1 | S2 | S2n | S3 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| M1 | scan | 0.235366 | 0.041159 | 0.035516 | 0.037761 | 0.349453 |
| M1 | A1 | — | 0.013314 | 0.016362 | 0.015566 | 0.267811 |
| M1 | A2 | — | 0.01546 | 0.018676 | 0.020319 | 0.29396 |
| M1 | A3 | — | 0.018023 | 0.01691 | 0.01505 | 0.307765 |
| M1 | A4 | — | 0.017279 | 0.020536 | 0.017977 | 0.307862 |
| M2 | scan | — | — | — | — | — |
| M2 | A1 | — | — | — | — | — |
| M2 | A2 | — | — | — | — | — |
| M2 | A3 | — | — | — | — | — |
| M2 | A4 | — | — | — | — | — |
| M3 | scan | 0.210635 | 0.031907 | 0.037105 | 0.035709 | 0.289449 |
| M3 | A1 | — | 0.012751 | 0.012119 | 0.011607 | 0.234419 |
| M3 | A2 | — | 0.014033 | 0.011241 | 0.013251 | 0.298741 |
| M3 | A3 | — | 0.016764 | 0.01786 | 0.017602 | 0.250086 |
| M3 | A4 | — | 0.015279 | 0.016038 | 0.01663 | 0.234823 |

## First-observed query latency

First-observed figures reflect unequal cache conditions because the harness scanned C-full before the timed rounds without equivalent scans of C-naive or S3.

| Moment | Style | Query | First observed seconds |
| --- | --- | --- | ---: |
| M1 | S0 | scan | 0.243402 |
| M1 | S1 | A1 | 0.019011 |
| M1 | S1 | A2 | 0.0717 |
| M1 | S1 | A3 | 0.022239 |
| M1 | S1 | A4 | 0.018633 |
| M1 | S1 | scan | 0.044223 |
| M1 | S2 | A1 | 0.020218 |
| M1 | S2 | A2 | 0.016391 |
| M1 | S2 | A3 | 0.021904 |
| M1 | S2 | A4 | 0.069475 |
| M1 | S2 | scan | 0.043972 |
| M1 | S2n | A1 | 0.022733 |
| M1 | S2n | A2 | 0.019752 |
| M1 | S2n | A3 | 0.018364 |
| M1 | S2n | A4 | 0.027465 |
| M1 | S2n | scan | 0.043252 |
| M1 | S3 | A1 | 0.27695 |
| M1 | S3 | A2 | 0.265803 |
| M1 | S3 | A3 | 0.291675 |
| M1 | S3 | A4 | 0.450029 |
| M1 | S3 | scan | 0.382946 |
| M2 | S1 | scan | 0.044091 |
| M2 | S2n | scan | 0.038156 |
| M2 | S3 | scan | 0.341126 |
| M3 | S0 | scan | 0.197238 |
| M3 | S1 | A1 | 0.019795 |
| M3 | S1 | A2 | 0.01489 |
| M3 | S1 | A3 | 0.01542 |
| M3 | S1 | A4 | 0.01697 |
| M3 | S1 | scan | 0.037294 |
| M3 | S2 | A1 | 0.012861 |
| M3 | S2 | A2 | 0.013825 |
| M3 | S2 | A3 | 0.014677 |
| M3 | S2 | A4 | 0.017048 |
| M3 | S2 | scan | 0.031719 |
| M3 | S2n | A1 | 0.01349 |
| M3 | S2n | A2 | 0.014168 |
| M3 | S2n | A3 | 0.015288 |
| M3 | S2n | A4 | 0.018444 |
| M3 | S2n | scan | 0.027175 |
| M3 | S3 | A1 | 0.30879 |
| M3 | S3 | A2 | 0.242248 |
| M3 | S3 | A3 | 0.353839 |
| M3 | S3 | A4 | 0.234048 |
| M3 | S3 | scan | 0.279167 |

## M3 point lookup (A3) ClickHouse read_rows

| Style | First observed rows read | Warm min rows read | Warm max rows read |
| --- | ---: | ---: | ---: |
| S1 | 523 | 523 | 523 |
| S2 | 523 | 523 | 523 |
| S2n | 523 | 523 | 523 |
| S3 | 3164 | 3164 | 3164 |

| Style | Peak ClickHouse query memory bytes |
| --- | ---: |
| S0 | 26781656 |
| S1 | 13468492 |
| S2 | 13982281 |
| S2n | 19241649 |
| S3 | 31867823 |

| Delivery phase | Observed rows or events per second |
| --- | ---: |
| Bootstrap rows | 466.419 |
| Baseline delivery rows | 359.592 |
| Serial mutation delivery events | 59.904 |
| Mutation delivery wait events | 90.29 |

| Target phase | Projected seconds |
| --- | ---: |
| Baseline compaction | 27 |
| Baseline delivery | 556 |
| Benchmark and query verification | 10881 |
| Bootstrap | 429 |
| Control replay | 468 |
| Mutation delivery | 2287 |
| Other fixture work | 2121 |
| PostgreSQL seed | 195 |
| Python canonical verification | 139 |
