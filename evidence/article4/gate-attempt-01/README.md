# ClickHouse destination evidence

Run result **fail**.

Both controls are synthetic test fixtures. Estuary was outside this experiment. C-full models an upstream fill. C-naive models the obvious way of writing a patch as a replacement row. S1 is a stale-read diagnostic.

The fixture seeded 1 orders with 3072-byte items and planned 1 mutation transactions.

The run stopped at `provision` with `RuntimeError`. The failure detail is in observation.json.
