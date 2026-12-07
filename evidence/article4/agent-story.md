# Agent story

## Goal

Analysts can't query Boring CDC's ClickHouse output. Values sit as base64 cells in one generic history table, and there is no `orders` table to SELECT from. Give every configured source table a typed current-state view in ClickHouse that an analyst can query with plain SQL (`SELECT status, sum(amount) FROM <view> GROUP BY status`), with exactly the same correctness as the canonical query.

## First approach

I started from the checked-in canonical query and planned to put the typed projection around it. The generator would take the current capture epoch and fingerprinted column order from SQLite, combine those with the names and types in TOML, and return a string of view definitions. A separate example program would read the files and print the SQL. The fixture would apply it to a disposable server.

The starting tree was clean at `fd4b5e55a68b70700dad4885072612d95d72f4a3`. The tracker snapshot was in sync, and `boring-cdc-g01z.1` was ready under the Article 4 parent. The canonical query digest was `0c1a0008e94cc1104e2b6964d39cc9aae26cddb76ba1f38372dc7c5d5442c8df`. The DDL digest was `6762a99a357c01641af779be27a819909794097080a44ffaae0619266ccbb351`. I used the direct bead and contract reads when the context helper rejected its generated attachments with `E_CONTEXT_SCHEMA`. The tracker doctor also returned warnings about existing dependency edges and a SQLite sidecar. The orchestrator owns tracker changes.

The first component gate is one real snapshot row followed by one delivered update. SQL generation and Docker proof share the same interface, so I kept both in this worktree and ran the disposable checks serially. The rollback is a code revert and, for the fixture, removing its disposable containers.

## Review findings

The column-order review caught that TOML sorts column names alphabetically. The event encoder instead numbers the live columns in their captured order, beginning at zero. The test deliberately uses different values for `id` and `amount_cents`, both `int8`.

The query must keep its integrity check even if ClickHouse prunes the projected columns or pushes down a key predicate. I planned to move the canonical check to an uncorrelated scalar predicate and test a full read, a count, and a point lookup on a different key.

PostgreSQL may omit unchanged external TOAST bytes during an update. The key-change fixture writes fresh `items` bytes in the same statement as the new key. Another row gets a large explicit edit and then an update to a different column.

The production promotion controller is still open under `boring-cdc-m4-promotion`. The test writes a fixture selector to make the delivered generation live.

## First failures

The first pinned-server probe stopped after its version query because the interactive Docker client consumed the rest of the shell's input. I split out the client that reads SQL from stdin. The next probe decoded unpadded `_____w` as signed `-1` and `AQ` as boolean true. It then hit ClickHouse syntax error 62 because I had left the canonical query's semicolon inside a subquery. The generator strips the terminator before wrapping the query.

The first Rust build and the first end-to-end attempt both exited 101. I assumed the fingerprint type implemented display formatting. The generator now compares the parsed lowercase fingerprints as typed values and renders hex explicitly for SQL literals.

I found that the snapshot adapter accepts NULL for any column even though its non-NULL input types are limited to bigint and text. The fixture leaves the other types NULL in the snapshot and writes their concrete values through WAL after the first delivered update.

One rerun exited 127 during provisioning. I edited the script to add cleanup traps while Bash was still executing it. Bash resumed at a shifted offset in the build command. I left the script alone during subsequent runs.

The bootstrap then reached the first ClickHouse snapshot dispatch and reported `M5_SNAPSHOT_READBACK_FAILED`. I stopped the stalled fixture with exit 143. Its single self-signed certificate was marked as a CA and was also being served as the leaf. The fixture now uses the same CA-signed leaf setup as the Article 3 live probe.

## What the tests showed

The fixture delivered a real snapshot row and a WAL update before running the rest of the lifecycle. The original, unmodified canonical query and the generated view both matched PostgreSQL on keys -7, 4 and 12. The two bigint columns kept their own values. The large `items` edit survived a later TOAST patch, the moved key carried fresh `items`, and the deleted row stayed hidden after replaying a batch. The grouped SQL returned `paid` with total `-3980`.

I copied the healthy history into a second fixture generation and changed key -7's nullable `note` from explicit NULL to the raw `absent_for_schema` marker. The raw histories had different states. The typed results remained equal, and key 4 still had an empty string. This is a reader proof with a synthetic marker. The fixture did not run a PostgreSQL schema migration.

The scalar guard rejected a conflicting event payload, an orphan TOAST patch and a conflicting selector. I tested a full read, a count, a point lookup on a healthy key and a point lookup for a missing key. The guard still ran in those four shapes. The fixture also checked that no rows were visible before a selector existed. An unsupported type and a state file with two epoch rows each failed before writing any SQL.

The final run of `scripts/e2e/article4_views.sh` exited 0 with PostgreSQL 17.6 and ClickHouse 25.8.2.29. The fixture script SHA-256 was `89bd10954f75a534bb8557bec60566a000beec0e3146235a24ba59f4b52f6da1`. Its Python comparison used `decode_cell` from the existing Article 3 oracle. The comparison script SHA-256 was `5475119278397a9a64ef56f584ec18846e14cd69b7194bce672e2d2f4f3824be`.

The Article 4 and M1 CLI Rust tests exited 0, as did the M4 Rust tests and the pinned DDL check. The DDL check observed a real merge and reported fingerprint `2cc2798030e93ad1a0518c85daee857a59fc974ff95db2e9cc3cd4c9ef8b455b`.

The older `scripts/e2e/m1_cli_contract.sh` exited 1 when it expected `init --dry-run` to report an unavailable handler. The current init handler returns a different diagnostic. The generic `boring contract` check also exited 1 on the starting commit because it expects a TypeScript server entry. The repository's Rust and ClickHouse checks supplied the task evidence. The unchanged Beads snapshot still had 23 template warnings under `br lint`.

The generated DDL bakes in the capture epoch and the verified relation fingerprint. A new epoch needs fresh DDL. It follows the live generation within the pinned epoch and refuses unknown schema fingerprints. The experiment leaves production promotion and schema evolution to their existing owners.

I built the base commit in a temporary directory and ran its own binary with `init --dry-run`. It reproduced the legacy shell probe's failed assertion, with exit 4, empty standard output and a different standard-error prefix. The unchanged `scripts/e2e/m4_clickhouse_wire.sh` exited 0, including live object inspection, restart readback and rejection of a missing view and conflicting selector. Formatting and Clippy also exited 0.
