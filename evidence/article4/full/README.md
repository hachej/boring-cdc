# ClickHouse destination evidence

Run result **pass**.

The test made the generation live through a fixture selector because the product has no promotion controller yet.

Both controls are synthetic test fixtures. Estuary was outside this experiment. C-full models an upstream fill. C-naive models the obvious way of writing a patch as a replacement row. S1 is a stale-read diagnostic.

PostgreSQL recorded 2048 seeded orders with 3072-byte items.

The smaller probe exercised every workload case. Its seed relation and history parts fit the unchanged limits. The larger probe confirmed that the late history readback scans more rows as parts accumulate. The bounded serial catch-up left room for the analyst query repeats.

Bootstrap reached a complete anchor in 2.96896 seconds.

Baseline delivery took 3.524349 seconds after that anchor.

The last mutation reached durable capture 7.054731 seconds after the first mutation submission. The destination checkpoint reached it after 7.403256 seconds. The fixture waited for each checkpoint before submitting the next transaction.

Waiting for PostgreSQL commits took 0.753798 seconds in total. Waiting for durable capture took 3.434962 seconds after those commits. Waiting for ClickHouse delivery took another 3.214304 seconds.

The canonical cross-check took 0.868911 seconds during preflight.

History contained 1502 unchanged-TOAST cells.

Correctness compares keyed rows with PostgreSQL. Wrong values count rows per key, so duplicates can contribute. S0 reports raw canonical scan latency only.

Reporting wrong C-naive items requires per-scan proof against the predicted key set.

Compare query styles using the median of 5 warm repeats in randomized order when all repeats qualified. Each recorded server query profile is keyed by its log comment.

M2 recorded 5 qualifying scans, and any unobserved M2 timing lacked recorded overlap with an active merge on the queried table.

| Probe seed rows | Bootstrap s | Baseline delivery s | Mutation catch-up s | History parts | Seed relation bytes |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 2048 | 2.912366 | 3.575566 | 8.44708 | 17 | 8781824 |
| 4096 | 5.181936 | 7.135925 | 13.870461 | 28 | 17465344 |

## Correctness by merge phase and query style

| Moment | Style | Rows | Duplicate rows | Deleted rows | Wrong non-TOAST | Wrong items |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| M1 | S0 | latency only | — | — | — | — |
| M1 | S1 | 3638 | 1527 | 126 | 1503 | 100 |
| M1 | S2 | 1985 | 0 | 0 | 0 | 0 |
| M1 | S2n | 1985 | 0 | 0 | 0 | — |
| M1 | S3 | 1985 | 0 | 0 | 0 | 0 |
| M2 | S0 | latency only | — | — | — | — |
| M2 | S1 | 3638 | 1527 | 126 | 1503 | 100 |
| M2 | S2 | 1985 | 0 | 0 | 0 | 0 |
| M2 | S2n | 1985 | 0 | 0 | 0 | — |
| M2 | S3 | 1985 | 0 | 0 | 0 | 0 |
| M3 | S0 | latency only | — | — | — | — |
| M3 | S1 | 1985 | 0 | 0 | 0 | 0 |
| M3 | S2 | 1985 | 0 | 0 | 0 | 0 |
| M3 | S2n | 1985 | 0 | 0 | 0 | — |
| M3 | S3 | 1985 | 0 | 0 | 0 | 0 |

## Warm median query latency in seconds

| Moment | Query | S0 | S1 | S2 | S2n | S3 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| M1 | scan | 0.608521 | 0.218301 | 0.121615 | 0.098691 | 0.792122 |
| M1 | A1 | — | 0.022424 | 0.021009 | 0.021172 | 0.703171 |
| M1 | A2 | — | 0.020878 | 0.02777 | 0.019902 | 0.641232 |
| M1 | A3 | — | 0.023686 | 0.024982 | 0.021416 | 0.737393 |
| M1 | A4 | — | 0.023305 | 0.02665 | 0.028626 | 0.810689 |
| M2 | scan | — | — | — | — | — |
| M2 | A1 | — | — | — | — | — |
| M2 | A2 | — | — | — | — | — |
| M2 | A3 | — | — | — | — | — |
| M2 | A4 | — | — | — | — | — |
| M3 | scan | 0.594249 | 0.160396 | 0.166137 | 0.139812 | 0.678706 |
| M3 | A1 | — | 0.013932 | 0.01326 | 0.014411 | 0.717673 |
| M3 | A2 | — | 0.015459 | 0.017225 | 0.01464 | 0.661875 |
| M3 | A3 | — | 0.01574 | 0.023295 | 0.020833 | 0.672257 |
| M3 | A4 | — | 0.026116 | 0.024145 | 0.020751 | 0.702779 |

## First-observed query latency

First-observed figures reflect cache conditions that the recorded run did not equalize across query styles.

| Moment | Style | Query | First observed seconds |
| --- | --- | --- | ---: |
| M1 | S0 | scan | 0.568099 |
| M1 | S1 | A1 | 0.013494 |
| M1 | S1 | A2 | 0.022531 |
| M1 | S1 | A3 | 0.017343 |
| M1 | S1 | A4 | 0.021759 |
| M1 | S1 | scan | 0.194463 |
| M1 | S2 | A1 | 0.026258 |
| M1 | S2 | A2 | 0.019553 |
| M1 | S2 | A3 | 0.019904 |
| M1 | S2 | A4 | 0.024699 |
| M1 | S2 | scan | 0.111174 |
| M1 | S2n | A1 | 0.01837 |
| M1 | S2n | A2 | 0.019079 |
| M1 | S2n | A3 | 0.013855 |
| M1 | S2n | A4 | 0.03058 |
| M1 | S2n | scan | 0.103201 |
| M1 | S3 | A1 | 0.636141 |
| M1 | S3 | A2 | 0.637621 |
| M1 | S3 | A3 | 0.740668 |
| M1 | S3 | A4 | 0.695739 |
| M1 | S3 | scan | 0.736903 |
| M2 | S0 | scan | 0.809758 |
| M2 | S1 | scan | 0.34211 |
| M2 | S2 | A1 | 0.091888 |
| M2 | S2 | scan | 0.239552 |
| M2 | S2n | A1 | 0.078646 |
| M2 | S2n | A3 | 0.050268 |
| M2 | S2n | scan | 0.221822 |
| M2 | S3 | A3 | 0.830678 |
| M2 | S3 | scan | 0.888031 |
| M3 | S0 | scan | 0.582071 |
| M3 | S1 | A1 | 0.012311 |
| M3 | S1 | A2 | 0.014885 |
| M3 | S1 | A3 | 0.012964 |
| M3 | S1 | A4 | 0.03277 |
| M3 | S1 | scan | 0.174879 |
| M3 | S2 | A1 | 0.012255 |
| M3 | S2 | A2 | 0.015556 |
| M3 | S2 | A3 | 0.022371 |
| M3 | S2 | A4 | 0.028148 |
| M3 | S2 | scan | 0.160492 |
| M3 | S2n | A1 | 0.01831 |
| M3 | S2n | A2 | 0.023655 |
| M3 | S2n | A3 | 0.029434 |
| M3 | S2n | A4 | 0.026686 |
| M3 | S2n | scan | 0.110184 |
| M3 | S3 | A1 | 0.711429 |
| M3 | S3 | A2 | 0.755991 |
| M3 | S3 | A3 | 0.610101 |
| M3 | S3 | A4 | 0.668473 |
| M3 | S3 | scan | 0.661571 |
