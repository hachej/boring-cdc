# Article-scale ClickHouse destination evidence

Run result **pass**.

The test made the generation live through a fixture selector because the product has no promotion controller yet.

Both controls are synthetic test fixtures. Estuary was outside this experiment. C-full fills in unchanged items before writing each replacement row. C-naive writes the patch as a replacement row with NULL items when the patch leaves items unchanged. S1 is a stale-read diagnostic.

PostgreSQL recorded 200000 seeded orders with 3072-byte items.

ClickHouse checkpointed 277 mutation transactions with 137004 events.

The fixture config allows 4294967296 bytes for concurrent backfill and 12884901888 bytes for total connector state. The preflight records free space for the Docker and journal volumes.

The replay spool budget was 5368709120 bytes. The Docker free-space budget was 10737418240 bytes.

This is the article workload. Baseline parts were compacted before the mutation phase. The run uses the generated view and the medium probe deadline calibration.

Waiting for PostgreSQL commits took 28.195666 seconds in total. Waiting for durable capture took 417.404299 seconds after those commits. Waiting for ClickHouse delivery took another 123.922529 seconds.

The canonical cross-check took 61.864618 seconds during preflight.

Fixture wall time was 4315.649069 seconds.

History contained 120002 unchanged-TOAST cells.

Correctness compares keyed rows with PostgreSQL. Wrong values count rows per key, so duplicates can contribute. S0 reports raw canonical scan latency only.

S3 timing uses the generated typed view. Python decoding supplies an independent correctness check.

M1 ran with merges stopped. M2 ran during a merge on the queried table. M3 ran after merges completed. A dash marks an unavailable value.

The keys with wrong C-naive items matched the predicted set.

Compare query styles using the median of 5 warm repeats in randomized order when all repeats qualified. Each recorded server query profile is keyed by its log comment.

M2 recorded 3 qualifying scans, and any unobserved M2 timing lacked recorded overlap with an active merge on the queried table.

The generated view DDL has SHA-256 digest `2b6659579bcde9529192c3143a58d568a38ad4b0bdd55942a72769d71cfc949d`.

## Correctness by merge phase and query style

| Moment | Style | Rows | Duplicate rows | Deleted rows | Wrong non-TOAST | Wrong items | Predicted C-naive wrong items |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| M1 | S0 | latency only | — | — | — | — | — |
| M1 | S1 | 327003 | 122002 | 10001 | 120003 | 8000 | — |
| M1 | S2 | 195000 | 0 | 0 | 0 | 0 | — |
| M1 | S2n | 195000 | 0 | 0 | 0 | 38002 | 38002 |
| M1 | S3 | 195000 | 0 | 0 | 0 | 0 | — |
| M2 | S0 | unobserved | — | — | — | — | — |
| M2 | S1 | 327003 | 122002 | 10001 | 120003 | 8000 | — |
| M2 | S2 | unobserved | — | — | — | — | — |
| M2 | S2n | 195000 | 0 | 0 | 0 | 38002 | 38002 |
| M2 | S3 | 195000 | 0 | 0 | 0 | 0 | — |
| M3 | S0 | latency only | — | — | — | — | — |
| M3 | S1 | 195000 | 0 | 0 | 0 | 0 | — |
| M3 | S2 | 195000 | 0 | 0 | 0 | 0 | — |
| M3 | S2n | 195000 | 0 | 0 | 0 | 38002 | 38002 |
| M3 | S3 | 195000 | 0 | 0 | 0 | 0 | — |

## Warm median query latency in seconds

| Moment | Query | S0 | S1 | S2 | S2n | S3 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| M1 | scan | 30.049923 | 4.53607 | 2.469206 | 2.122032 | 26.02117 |
| M1 | A1 | — | 0.049557 | 0.126833 | 0.105356 | 25.135638 |
| M1 | A2 | — | 0.05466 | 0.12381 | 0.119978 | 24.373171 |
| M1 | A3 | — | 0.05525 | 0.074797 | 0.075665 | 24.095822 |
| M1 | A4 | — | 0.50804 | 0.675578 | 0.461579 | 25.400817 |
| M2 | scan | — | — | — | — | — |
| M2 | A1 | — | — | — | — | — |
| M2 | A2 | — | — | — | — | — |
| M2 | A3 | — | — | — | — | — |
| M2 | A4 | — | — | — | — | — |
| M3 | scan | 27.391674 | 2.041572 | 1.994409 | 1.598457 | 22.496672 |
| M3 | A1 | — | 0.021625 | 0.029661 | 0.029665 | 21.36049 |
| M3 | A2 | — | 0.023328 | 0.030297 | 0.033642 | 21.683183 |
| M3 | A3 | — | 0.017962 | 0.064749 | 0.03419 | 21.569432 |
| M3 | A4 | — | 0.467872 | 0.359742 | 0.329896 | 21.116713 |

## First-observed query latency

First-observed figures reflect unequal cache conditions because the harness scanned C-full before the timed rounds without equivalent scans of C-naive or S3.

| Moment | Style | Query | First observed seconds |
| --- | --- | --- | ---: |
| M1 | S0 | scan | 33.814456 |
| M1 | S1 | A1 | 0.052273 |
| M1 | S1 | A2 | 0.101885 |
| M1 | S1 | A3 | 0.035682 |
| M1 | S1 | A4 | 0.5337 |
| M1 | S1 | scan | 4.998799 |
| M1 | S2 | A1 | 0.155407 |
| M1 | S2 | A2 | 0.136072 |
| M1 | S2 | A3 | 0.105818 |
| M1 | S2 | A4 | 0.8185 |
| M1 | S2 | scan | 2.663436 |
| M1 | S2n | A1 | 0.120344 |
| M1 | S2n | A2 | 0.130327 |
| M1 | S2n | A3 | 0.066164 |
| M1 | S2n | A4 | 0.542121 |
| M1 | S2n | scan | 2.229911 |
| M1 | S3 | A1 | 25.899343 |
| M1 | S3 | A2 | 25.471752 |
| M1 | S3 | A3 | 23.369459 |
| M1 | S3 | A4 | 27.80934 |
| M1 | S3 | scan | 30.595992 |
| M2 | S1 | scan | 6.483653 |
| M2 | S2n | scan | 2.572526 |
| M2 | S3 | scan | 26.165739 |
| M3 | S0 | scan | 26.840278 |
| M3 | S1 | A1 | 0.024777 |
| M3 | S1 | A2 | 0.030004 |
| M3 | S1 | A3 | 0.013518 |
| M3 | S1 | A4 | 0.798876 |
| M3 | S1 | scan | 1.970908 |
| M3 | S2 | A1 | 0.026218 |
| M3 | S2 | A2 | 0.036649 |
| M3 | S2 | A3 | 0.049318 |
| M3 | S2 | A4 | 0.373546 |
| M3 | S2 | scan | 2.343962 |
| M3 | S2n | A1 | 0.022274 |
| M3 | S2n | A2 | 0.024944 |
| M3 | S2n | A3 | 0.036559 |
| M3 | S2n | A4 | 0.335071 |
| M3 | S2n | scan | 1.63827 |
| M3 | S3 | A1 | 23.028008 |
| M3 | S3 | A2 | 21.93708 |
| M3 | S3 | A3 | 20.627005 |
| M3 | S3 | A4 | 21.263055 |
| M3 | S3 | scan | 23.676012 |

## M3 point lookup (A3) ClickHouse read_rows

| Style | First observed rows read | Warm min rows read | Warm max rows read |
| --- | ---: | ---: | ---: |
| S1 | 3359 | 3359 | 3359 |
| S2 | 3359 | 3359 | 3359 |
| S2n | 8192 | 8192 | 8192 |
| S3 | 1348020 | 1348020 | 1348020 |

## Peak ClickHouse resource use by query style

| Style | Peak ClickHouse query memory bytes | Peak rows read by a query |
| --- | ---: | ---: |
| S0 | 6954205043 | 1348020 |
| S1 | 245482692 | 337004 |
| S2 | 767431595 | 348588 |
| S2n | 446034027 | 348588 |
| S3 | 3656806902 | 1685024 |

## Storage before and after the merge

ClickHouse counts physical rows in active parts. PostgreSQL counts live orders.

| Moment | Relation | Bytes | Rows | Active parts | History rows per live order |
| --- | --- | ---: | ---: | ---: | ---: |
| Before merge | History | 892255059 | 337004 | 278 | 1.728226 |
| Before merge | C-full | 1012223578 | 337004 | 278 | — |
| Before merge | C-naive | 642340269 | 337004 | 278 | — |
| Before merge | PostgreSQL | 882196480 | 195000 | — | — |
| After merge | History | 886940470 | 337004 | 1 | 1.728226 |
| After merge | C-full | 603525101 | 205001 | 1 | — |
| After merge | C-naive | 486399925 | 205001 | 1 | — |
| After merge | PostgreSQL | 882196480 | 195000 | — | — |

## Bootstrap and delivery

Baseline delivery starts after bootstrap. The mutation rate includes serial submission, capture, and delivery through the terminal fence.

| Phase | Seconds | Rows or events per second |
| --- | ---: | ---: |
| Bootstrap | 234.483958 | 852.937 |
| Baseline delivery | 329.799775 | 606.429 |
| Mutations through the terminal fence | 569.536617 | 240.553 |
| Waiting for mutation delivery | 123.922529 | 1105.562 |
