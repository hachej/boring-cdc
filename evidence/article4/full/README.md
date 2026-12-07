# ClickHouse destination evidence

Run result **pass**.

The test made the generation live through a fixture selector because the product has no promotion controller yet.

Both controls are synthetic test fixtures. Estuary was outside this experiment. C-full models an upstream fill. C-naive models the obvious way of writing a patch as a replacement row. S1 is a stale-read diagnostic.

The fixture seeded 2048 orders with 3072-byte items and planned 9 mutation transactions.

The smaller probe exercised every workload case. Its seed relation and history parts fit the unchanged limits. The larger probe confirmed that the late history readback scans more rows as parts accumulate. The bounded serial catch-up left room for the analyst query repeats.

Bootstrap reached a complete anchor in 2.96896 seconds.

Baseline delivery took 3.524349 seconds after that anchor.

The last mutation reached durable capture 7.054731 seconds after the first mutation submission. The destination checkpoint reached it after 7.403256 seconds. The fixture waited for each checkpoint before submitting the next transaction.

Waiting for PostgreSQL commits took 0.753798 seconds in total. Waiting for durable capture took 3.434962 seconds after those commits. Waiting for ClickHouse delivery took another 3.214304 seconds.

The full S3 scan with Python decoding took 0.868911 seconds during preflight.

| Probe seed rows | Bootstrap s | Baseline delivery s | Mutation catch-up s | History parts | Seed relation bytes |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 2048 | 2.912366 | 3.575566 | 8.44708 | 17 | 8781824 |
| 4096 | 5.181936 | 7.135925 | 13.870461 | 28 | 17465344 |

History contained 1502 unchanged-TOAST cells.

Correctness compares keyed rows with PostgreSQL. Wrong values count rows per key, so duplicates can contribute. S0 reports raw canonical scan latency only. S3 runs the unmodified canonical SQL and decodes and evaluates the analyst queries in Python. The preflight had already queried history. Warm samples use randomized execution order and existing cache state.

| Moment | Style | Rows | Duplicate rows | Deleted rows | Wrong non-TOAST | Wrong items |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| M1 | S0 | latency only | — | — | — | — |
| M1 | S1 | 3638 | 1527 | 126 | 1503 | 100 |
| M1 | S2 | 1985 | 0 | 0 | 0 | 0 |
| M1 | S2n | 1985 | 0 | 0 | 0 | 477 |
| M1 | S3 | 1985 | 0 | 0 | 0 | 0 |
| M2 | S0 | latency only | — | — | — | — |
| M2 | S1 | 3638 | 1527 | 126 | 1503 | 100 |
| M2 | S2 | 1985 | 0 | 0 | 0 | 0 |
| M2 | S2n | 1985 | 0 | 0 | 0 | 477 |
| M2 | S3 | 1985 | 0 | 0 | 0 | 0 |
| M3 | S0 | latency only | — | — | — | — |
| M3 | S1 | 1985 | 0 | 0 | 0 | 0 |
| M3 | S2 | 1985 | 0 | 0 | 0 | 0 |
| M3 | S2n | 1985 | 0 | 0 | 0 | 477 |
| M3 | S3 | 1985 | 0 | 0 | 0 | 0 |

See timings.json for first observed and warm samples, and storage.json for active parts, rows and bytes.
Missing merge measurements mean the query lacked a verified overlap with an active merge on its own table. The first merge-time scans ran concurrently.
