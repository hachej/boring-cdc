# ClickHouse destination evidence

Run result **pass**.

The test made the generation live through a fixture selector because the product has no promotion controller yet.

Both controls are synthetic test fixtures. Estuary was outside this experiment. C-full models an upstream fill. C-naive models the obvious way of writing a patch as a replacement row. S1 is a stale-read diagnostic.

PostgreSQL recorded 4096 seeded orders with 3072-byte items.

Bootstrap reached a complete anchor in 5.181936 seconds.

Baseline delivery took 7.135925 seconds after that anchor.

The last mutation reached durable capture 13.280471 seconds after the first mutation submission. The destination checkpoint reached it after 13.870461 seconds. The fixture waited for each checkpoint before submitting the next transaction.

Waiting for PostgreSQL commits took 1.238667 seconds in total. Waiting for durable capture took 8.176847 seconds after those commits. Waiting for ClickHouse delivery took another 4.45464 seconds.

The canonical cross-check took 1.150132 seconds during preflight.

History contained 3002 unchanged-TOAST cells.

Correctness compares keyed rows with PostgreSQL. Wrong values count rows per key, so duplicates can contribute. S0 reports raw canonical scan latency only.

Reporting wrong C-naive items requires per-scan proof against the predicted key set.

Compare query styles using the median of 5 warm repeats in randomized order when all repeats qualified. Each recorded server query profile is keyed by its log comment.

## Correctness by merge phase and query style

| Moment | Style | Rows | Duplicate rows | Deleted rows | Wrong non-TOAST | Wrong items |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| M1 | S0 | not measured | — | — | — | — |
| M1 | S1 | not measured | — | — | — | — |
| M1 | S2 | 3971 | 0 | 0 | 0 | 0 |
| M1 | S2n | 3971 | 0 | 0 | 0 | — |
| M1 | S3 | not measured | — | — | — | — |

## Warm median query latency in seconds

| Moment | Query | S0 | S1 | S2 | S2n | S3 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| M1 | scan | — | — | — | — | — |

## First-observed query latency

First-observed figures reflect cache conditions that the recorded run did not equalize across query styles.

| Moment | Style | Query | First observed seconds |
| --- | --- | --- | ---: |
| M1 | S2 | scan | 0.172692 |
| M1 | S2n | scan | 0.149773 |
