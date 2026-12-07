# ClickHouse destination evidence

Run result **pass**.

The test made the generation live through a fixture selector because the product has no promotion controller yet.

Both controls are synthetic test fixtures. Estuary was outside this experiment. C-full models an upstream fill. C-naive models the obvious way of writing a patch as a replacement row. S1 is a stale-read diagnostic.

PostgreSQL recorded 1 seeded orders with 3072-byte items.

ClickHouse checkpointed 1 mutation transactions with 1 events.

The fixture config allows 4294967296 bytes for concurrent backfill and 12884901888 bytes for total connector state. The preflight records free space for the Docker and journal volumes.

Bootstrap reached a complete anchor in 0.555425 seconds.

Baseline delivery took 0.89468 seconds after that anchor.

The last mutation reached durable capture 0.157335 seconds after the first mutation submission. The destination checkpoint reached it after 0.562916 seconds. The fixture waited for each checkpoint before submitting the next transaction.

Waiting for PostgreSQL commits took 0.121182 seconds in total. Waiting for durable capture took 0.036141 seconds after those commits. Waiting for ClickHouse delivery took another 0.405581 seconds.

The full S3 scan with Python decoding took 0.17454 seconds during preflight.

History contained 1 unchanged-TOAST cells.
