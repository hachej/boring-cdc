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

The canonical cross-check took 0.330082 seconds during preflight.

History contained 242 unchanged-TOAST cells.

Correctness compares keyed rows with PostgreSQL. Wrong values count rows per key, so duplicates can contribute. S0 reports raw canonical scan latency only.

S3 timing uses a fixture SQL projection of the canonical query. Python decoding supplies an independent correctness check.

The keys with wrong C-naive items matched the predicted set.

Compare query styles using the median of 5 warm repeats in randomized order when all repeats qualified. Each recorded server query profile is keyed by its log comment.

M2 recorded 1 qualifying scan, and any unobserved M2 timing lacked recorded overlap with an active merge on the queried table.

The target wall-time projection is 16875 seconds. It scales phase rates from this probe and leaves the generated view and large-part readback costs to the article-scale run.

## Correctness by merge phase and query style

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

## Warm median query latency in seconds

| Moment | Query | S0 | S1 | S2 | S2n | S3 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| M1 | scan | 0.234888 | 0.044857 | 0.043527 | 0.037539 | 0.311914 |
| M1 | A1 | — | 0.016531 | 0.01815 | 0.016006 | 0.276816 |
| M1 | A2 | — | 0.01546 | 0.016923 | 0.020962 | 0.249231 |
| M1 | A3 | — | 0.018884 | 0.020659 | 0.018629 | 0.225437 |
| M1 | A4 | — | 0.017042 | 0.01982 | 0.018879 | 0.252278 |
| M2 | scan | — | — | — | — | — |
| M2 | A1 | — | — | — | — | — |
| M2 | A2 | — | — | — | — | — |
| M2 | A3 | — | — | — | — | — |
| M2 | A4 | — | — | — | — | — |
| M3 | scan | 0.2247 | 0.032602 | 0.035849 | 0.032404 | 0.25268 |
| M3 | A1 | — | 0.012105 | 0.011792 | 0.01176 | 0.200488 |
| M3 | A2 | — | 0.011386 | 0.01224 | 0.012666 | 0.177656 |
| M3 | A3 | — | 0.015614 | 0.014966 | 0.015042 | 0.186786 |
| M3 | A4 | — | 0.016003 | 0.016075 | 0.01493 | 0.235111 |

## First-observed query latency

First-observed figures reflect unequal cache conditions because the harness scanned C-full before the timed rounds without equivalent scans of C-naive or S3.

| Moment | Style | Query | First observed seconds |
| --- | --- | --- | ---: |
| M1 | S0 | scan | 0.274227 |
| M1 | S1 | A1 | 0.012258 |
| M1 | S1 | A2 | 0.074411 |
| M1 | S1 | A3 | 0.017909 |
| M1 | S1 | A4 | 0.017896 |
| M1 | S1 | scan | 0.051257 |
| M1 | S2 | A1 | 0.022387 |
| M1 | S2 | A2 | 0.019061 |
| M1 | S2 | A3 | 0.027609 |
| M1 | S2 | A4 | 0.057485 |
| M1 | S2 | scan | 0.033999 |
| M1 | S2n | A1 | 0.014203 |
| M1 | S2n | A2 | 0.018378 |
| M1 | S2n | A3 | 0.01988 |
| M1 | S2n | A4 | 0.021051 |
| M1 | S2n | scan | 0.042306 |
| M1 | S3 | A1 | 0.246543 |
| M1 | S3 | A2 | 0.245494 |
| M1 | S3 | A3 | 0.279353 |
| M1 | S3 | A4 | 0.402993 |
| M1 | S3 | scan | 0.292281 |
| M2 | S3 | scan | 0.243074 |
| M3 | S0 | scan | 0.183966 |
| M3 | S1 | A1 | 0.014574 |
| M3 | S1 | A2 | 0.015518 |
| M3 | S1 | A3 | 0.017358 |
| M3 | S1 | A4 | 0.01645 |
| M3 | S1 | scan | 0.050649 |
| M3 | S2 | A1 | 0.011404 |
| M3 | S2 | A2 | 0.011794 |
| M3 | S2 | A3 | 0.017575 |
| M3 | S2 | A4 | 0.01388 |
| M3 | S2 | scan | 0.030652 |
| M3 | S2n | A1 | 0.01369 |
| M3 | S2n | A2 | 0.019461 |
| M3 | S2n | A3 | 0.015621 |
| M3 | S2n | A4 | 0.019522 |
| M3 | S2n | scan | 0.035137 |
| M3 | S3 | A1 | 0.20608 |
| M3 | S3 | A2 | 0.210386 |
| M3 | S3 | A3 | 0.315338 |
| M3 | S3 | A4 | 0.218881 |
| M3 | S3 | scan | 0.236148 |

## M3 point lookup (A3) ClickHouse read_rows

| Style | First observed rows read | Warm min rows read | Warm max rows read |
| --- | ---: | ---: | ---: |
| S1 | 523 | 523 | 523 |
| S2 | 523 | 523 | 523 |
| S2n | 523 | 523 | 523 |
| S3 | 3164 | 3164 | 3164 |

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
