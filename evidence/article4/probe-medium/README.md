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

The canonical cross-check took 7.758269 seconds during preflight.

History contained 12002 unchanged-TOAST cells.

Correctness compares keyed rows with PostgreSQL. Wrong values count rows per key, so duplicates can contribute. S0 reports raw canonical scan latency only.

S3 timing uses a fixture SQL projection of the canonical query. Python decoding supplies an independent correctness check.

The keys with wrong C-naive items matched the predicted set.

Compare query styles using the median of 5 warm repeats in randomized order when all repeats qualified. Each recorded server query profile is keyed by its log comment.

M2 recorded 3 qualifying scans, and any unobserved M2 timing lacked recorded overlap with an active merge on the queried table.

The target wall-time projection is 5644 seconds. It scales phase rates from this probe and leaves the generated view and large-part readback costs to the article-scale run.

## Correctness by merge phase and query style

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

## Warm median query latency in seconds

| Moment | Query | S0 | S1 | S2 | S2n | S3 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| M1 | scan | 4.244843 | 0.56832 | 0.442645 | 0.37238 | 4.545691 |
| M1 | A1 | — | 0.017314 | 0.031992 | 0.030676 | 3.58912 |
| M1 | A2 | — | 0.018202 | 0.039357 | 0.033996 | 3.664288 |
| M1 | A3 | — | 0.028542 | 0.055359 | 0.041156 | 2.922669 |
| M1 | A4 | — | 0.095701 | 0.140001 | 0.121003 | 3.169487 |
| M2 | scan | — | — | — | — | — |
| M2 | A1 | — | — | — | — | — |
| M2 | A2 | — | — | — | — | — |
| M2 | A3 | — | — | — | — | — |
| M2 | A4 | — | — | — | — | — |
| M3 | scan | 5.567019 | 0.350681 | 0.341974 | 0.366902 | 5.447461 |
| M3 | A1 | — | 0.014631 | 0.020315 | 0.020804 | 4.764833 |
| M3 | A2 | — | 0.014517 | 0.017624 | 0.018502 | 4.636885 |
| M3 | A3 | — | 0.019156 | 0.04167 | 0.037139 | 3.930273 |
| M3 | A4 | — | 0.085431 | 0.098889 | 0.091484 | 4.151182 |

## First-observed query latency

First-observed figures reflect unequal cache conditions because the harness scanned C-full before the timed rounds without equivalent scans of C-naive or S3.

| Moment | Style | Query | First observed seconds |
| --- | --- | --- | ---: |
| M1 | S0 | scan | 4.312238 |
| M1 | S1 | A1 | 0.017529 |
| M1 | S1 | A2 | 0.055876 |
| M1 | S1 | A3 | 0.01767 |
| M1 | S1 | A4 | 0.0919 |
| M1 | S1 | scan | 0.710716 |
| M1 | S2 | A1 | 0.030423 |
| M1 | S2 | A2 | 0.029402 |
| M1 | S2 | A3 | 0.034743 |
| M1 | S2 | A4 | 0.173546 |
| M1 | S2 | scan | 0.421296 |
| M1 | S2n | A1 | 0.032893 |
| M1 | S2n | A2 | 0.024983 |
| M1 | S2n | A3 | 0.033843 |
| M1 | S2n | A4 | 0.124401 |
| M1 | S2n | scan | 0.404526 |
| M1 | S3 | A1 | 3.615118 |
| M1 | S3 | A2 | 3.769471 |
| M1 | S3 | A3 | 2.949374 |
| M1 | S3 | A4 | 3.122219 |
| M1 | S3 | scan | 4.996087 |
| M2 | S1 | scan | 0.64229 |
| M2 | S2n | scan | 0.347371 |
| M2 | S3 | scan | 4.70948 |
| M3 | S0 | scan | 5.952964 |
| M3 | S1 | A1 | 0.015609 |
| M3 | S1 | A2 | 0.017599 |
| M3 | S1 | A3 | 0.014473 |
| M3 | S1 | A4 | 0.134905 |
| M3 | S1 | scan | 0.304201 |
| M3 | S2 | A1 | 0.016857 |
| M3 | S2 | A2 | 0.023387 |
| M3 | S2 | A3 | 0.039028 |
| M3 | S2 | A4 | 0.094595 |
| M3 | S2 | scan | 0.414591 |
| M3 | S2n | A1 | 0.013477 |
| M3 | S2n | A2 | 0.015703 |
| M3 | S2n | A3 | 0.057823 |
| M3 | S2n | A4 | 0.095166 |
| M3 | S2n | scan | 0.327587 |
| M3 | S3 | A1 | 5.135943 |
| M3 | S3 | A2 | 4.701443 |
| M3 | S3 | A3 | 3.862943 |
| M3 | S3 | A4 | 4.17149 |
| M3 | S3 | scan | 5.770875 |

## M3 point lookup (A3) ClickHouse read_rows

| Style | First observed rows read | Warm min rows read | Warm max rows read |
| --- | ---: | ---: | ---: |
| S1 | 3359 | 3359 | 3359 |
| S2 | 3359 | 3359 | 3359 |
| S2n | 7101 | 7101 | 7101 |
| S3 | 134820 | 134820 | 134820 |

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
