# Article-scale ClickHouse destination evidence

Run result **pass**.

The test made the generation live through a fixture selector because the product has no promotion controller yet.

Both controls are synthetic test fixtures. Estuary was outside this experiment. C-full fills in unchanged items before writing each replacement row. C-naive writes the patch as a replacement row with NULL items when the patch leaves items unchanged. S1 is a stale-read diagnostic.

PostgreSQL recorded 1 seeded orders with 3072-byte items.

ClickHouse checkpointed 1 mutation transactions with 1 events.

The fixture config allows 4294967296 bytes for concurrent backfill and 12884901888 bytes for total connector state. The preflight records free space for the Docker and journal volumes.

The replay spool budget was 5368709120 bytes. The Docker free-space budget was 10737418240 bytes.

Waiting for PostgreSQL commits took 0.10015 seconds in total. Waiting for durable capture took 0.039293 seconds after those commits. Waiting for ClickHouse delivery took another 0.386389 seconds.

The canonical query with Python decoding took 0.19332 seconds during preflight.

Fixture wall time was 159.210298 seconds.

History contained 1 unchanged-TOAST cells.

The generated view DDL has SHA-256 digest `94f27cbb588dbb6ce72fd33ee392b9bc4bb8a0e230e2c575377195cfcbe12115`.

## Bootstrap and delivery

Baseline delivery starts after bootstrap. The mutation rate includes serial submission, capture, and delivery through the terminal fence.

| Phase | Seconds | Rows or events per second |
| --- | ---: | ---: |
| Bootstrap | 0.433605 | — |
| Baseline delivery | 0.875692 | — |
| Mutations through the terminal fence | 0.525841 | — |
| Waiting for mutation delivery | 0.386389 | — |
