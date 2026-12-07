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

## Review round 1

I added the contradictory-OID fixture case first. The first attempt failed to build because the shared Cargo target still held the earlier comparison build of the base binary. After forcing Cargo to rebuild the library from this worktree, the fixture reached the bad cell and exited 1. Its full read had accepted the cell tagged as text even though it held an eight-byte integer.

I moved the fingerprint check off the windowed deduplication query and into the same scoped history scan as the new cell checks. The check uses the captured column IDs and OIDs. It decodes fixed-width values to check their byte count and accepts only zero or one for booleans. The existing scalar guard still runs independently of the analyst's projection and key filter.

The first restricted-account run stopped on ClickHouse syntax error 62. The pinned server requires one grant target per statement. I split the grants and verified that the runtime account could insert history and lacked view-creation and selector-insert privileges. I also checked completed history inserts under the runtime username in the query log. An independent reader account runs the view checks.

The generation-switch fixture initially failed with error 206 because ClickHouse requires an alias for the joined `numbers(2)` table function. After I added the alias, both generations matched the oracle. The next fault check still accepted the bad OID. I isolated that in ClickHouse 25.8.2.29: a scoped `EXISTS` using the selected-generation CTE returned 0 over a row that the same scoped `count()` found. The guard now uses a direct scoped count. The fault fixture also verifies what it injected before attempting any view query.

The direct count then refused generation 2 on its first read. The fixture had used ClickHouse's `reinterpretAsString` to build its synthetic bigint cells. The pinned server stripped trailing zero bytes from the little-endian inputs, leaving two bytes for 1700 and 2000 before reversal. I verified that `reinterpretAsFixedString` preserved all eight bytes, then used it for the fixture's synthetic encoding.

The original fixture had one update per transaction and two generations with identical expected rows. I added two PostgreSQL updates to the same key in one transaction. Raw history showed one LSN and two transaction ordinals, and the final amount was -4321. A separate pair in generation 2 shares the earlier source-order fields and has mutation ordinals 0 and 1. Its earlier event ID sorts higher, so the final amount of 2000 proves the later mutation ordinal wins. Its earlier note was explicitly non-NULL. The later `absent_for_schema` cell cleared it, and the existing view returned NULL after the selector switched generations. The Python oracle now checks integer widths as well as OIDs.

The final pinned fixture rejected a contradictory OID under the expected fingerprint, a short bigint, an invalid boolean byte, and a mismatched fingerprint. The existing payload, TOAST, and selector cases also passed. Each fault was checked with a full read, a count, and point lookups on the affected key, an unaffected key, and a missing key.

The previous fingerprint check scanned the windowed deduplication query. The replacement reads the scoped history alongside the cell checks. The point lookup still pays the integrity checks for the selected data. In one successful fixture run, the tagged `article4_views.count` query reported 60 read rows, 5,798,882 bytes of memory, and 338 ms. `article4_views.point_lookup` reported 60 read rows, 5,691,030 bytes, and 284 ms. Both queries returned their expected results and the figures came from their completed `system.query_log` entries.

`cargo test --locked --lib article4_views`, `scripts/e2e/article4_views.sh`, `cargo fmt --check`, and `cargo clippy --locked --all-targets` each exited 0.

## Review round 2

The previous guard validated only explicit values. I injected an explicit NULL with a nonzero OID under the expected schema fingerprint. The baseline fixture exited 1 because the full read accepted it. The guard now checks every cell's ordinal and requires zero OID, zero typmod, and empty bytes on all three marker states. I added separate faults for the NULL marker's OID, typmod, bytes, and ordinal. Each fault is checked through the same full-read, count, and point-lookup guard.

The fixture also exported the PostgreSQL bootstrap account's password to its whole shell. The new check on the running connector's initial environment failed before the fix. I scoped `PGPASSWORD` to the `psql` helper and removed it explicitly at connector launch. The fixture checks that the runtime variables are present, that the administrative variables are absent, and that neither fixture PostgreSQL admin password appears anywhere in the connector's initial environment. The check reports only the result.

The pinned fixture rerun passed. The live connector environment check found the runtime credential variables and neither PostgreSQL fixture admin password. The view refused all four marker faults through full reads, counts, and point lookups. The healthy generations still matched their expected rows, including NULL, absent-for-schema, unchanged TOAST, and empty text. The guard still scans the selected history independently of the query's key filter.

`cargo test --locked --lib article4_views`, `scripts/e2e/article4_views.sh`, `cargo fmt --check`, and `cargo clippy --locked --all-targets` each exited 0.
