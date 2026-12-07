# ClickHouse destination evidence

Run result **pass**.

The test made the generation live through a fixture selector because the product has no promotion controller yet.

Both controls are synthetic test fixtures. Estuary was outside this experiment. C-full models an upstream fill. C-naive models the obvious way of writing a patch as a replacement row. S1 is a stale-read diagnostic.

The fixture seeded 4096 orders with 3072-byte items and planned 12 mutation transactions.

Bootstrap reached a complete anchor in 5.181936 seconds.

Baseline delivery took 7.135925 seconds after that anchor.

The last mutation reached durable capture 13.280471 seconds after the first mutation submission. The destination checkpoint reached it after 13.870461 seconds. The fixture waited for each checkpoint before submitting the next transaction.

Waiting for PostgreSQL commits took 1.238667 seconds in total. Waiting for durable capture took 8.176847 seconds after those commits. Waiting for ClickHouse delivery took another 4.45464 seconds.

The full S3 scan with Python decoding took 1.150132 seconds during preflight.

History contained 3002 unchanged-TOAST cells.

Correctness compares keyed rows with PostgreSQL. Wrong values count rows per key, so duplicates can contribute. S0 reports raw canonical scan latency only. S3 runs the unmodified canonical SQL and decodes and evaluates the analyst queries in Python. The preflight had already queried history. Warm samples use randomized execution order and existing cache state.

| Moment | Style | Rows | Duplicate rows | Deleted rows | Wrong non-TOAST | Wrong items |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| M1 | S0 | not measured | — | — | — | — |
| M1 | S1 | not measured | — | — | — | — |
| M1 | S2 | 3971 | 0 | 0 | 0 | 0 |
| M1 | S2n | 3971 | 0 | 0 | 0 | 952 |
| M1 | S3 | not measured | — | — | — | — |

See timings.json for first observed and warm samples, and storage.json for active parts, rows and bytes. Missing merge measurements mean the query lacked a verified overlap with an active merge on its own table.
