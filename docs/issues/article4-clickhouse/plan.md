# Article 4 evidence: CDC updates in ClickHouse (plan v1, 2026-12-07)

Repository: `~/projects/boring-cdc` (master `f5b15a50`). Consumer: Substack episode 4, "Vibe Coding a CDC Connector:
Updates in ClickHouse (4/5)". The author writes it on **2026-12-09 morning (Europe/Zurich)**. Every number he
uses must come from an executed run recorded here. Failed or slow results are results, and they are recorded
as such. Estuary is not touched: its side of the post comes from its docs.

## What the evidence must answer

| # | Post section | Question | Metric |
|---|---|---|---|
| Q1 | Challenge 1, latest version wins | On an update- and delete-heavy workload, at three moments (merges stopped, a merge in progress, after `OPTIMIZE … FINAL`), how do three query styles compare with PostgreSQL? | Per style × moment: live keys returned vs PG, duplicate keys, deleted keys still visible, rows with a wrong non-TOAST value |
| Q2 | Challenge 2, TOAST | Does each style keep `items` when an update didn't touch it? | Orders whose `items` is NULL, empty or wrong, per style. Gate: the count of `unchanged_toast` cells in history is > 0 (the trap was really exercised) |
| Q3 | Challenge 3, can an analyst query it? | (a) What does an analyst see today? (b) After the typed view exists: query latency and storage | (a) One raw history row and one canonical-query output row, verbatim (the data is synthetic). (b) Latency of 4 analyst queries per style (first run, plus the median of 5 warm runs); bytes on disk and rows for the history, the control table and the PG table (`pg_total_relation_size`); history rows per live row |
| Q4 | Bonus, schema change | (a) Add a nullable column mid-stream; (b) change a column type. What does Boring CDC actually do? | Exact observed behavior, error codes and operator steps. No fix is needed |
| Q5 | Context line | How long does delivery take for this workload? | Bootstrap wall time; mutation-phase catch-up (ClickHouse checkpoint == journal head) time; events/s |

## Workload (deterministic, seed `workload-v4-orders`)

- Same stack as article 3: PostgreSQL 17.6 and ClickHouse 25.8.2.29, pinned images, the `scripts/e2e/article3_bootstrap.sh` pattern.
- `public.orders(id int8 PK, status text not null, amount numeric(12,2) not null, items text not null, updated_at timestamptz not null)`.
  `ALTER TABLE public.orders ALTER COLUMN items SET STORAGE EXTERNAL` **before** the seed. `items` is ~3 KB of
  deterministic text (e.g. `repeat(md5(id::text), 96)`), so it is stored out of line and an update that doesn't
  touch it emits an unchanged-TOAST marker. Relation contract: `id int8`, `status text`, `amount numeric`,
  `items text`, `updated_at timestamptz`.
- Seed 200,000 rows (`status='created'`). Bootstrap with `boring-cdc run --bootstrap` (the article 3 path). Wait
  for baseline delivery.
- Mutation phase, after baseline delivery. Deterministic transactions of at most 500 row changes each (stay
  under the spool limits; confirm them):
  - lifecycle: orders 1..40,000 go `paid`, then `shipped`, then `delivered`, with `status` and `updated_at`
    only. That's 120,000 updates, and `items` is never touched.
  - deletes: 10,000 orders (`id % 10 = 0` within 100,001..200,000).
  - item edits: 2,000 orders get a new explicit `items` value.
  - inserts: 5,000 new orders.
- **Phase 0 throughput probe:** run 2% of the mutation phase first and measure delivery speed. If the full
  phase can't be delivered within ~30 minutes, scale the lifecycle down (keep the proportions) and record the
  scale actually used. Never claim the planned scale if it wasn't run.

## Naive control (a test fixture, not product code)

- ClickHouse table `bench.orders_rmt`: `ReplacingMergeTree(version, is_deleted) ORDER BY id`, typed columns,
  `items Nullable(String)`.
- It is fed **the same changes**: the orders events from `boring_cdc.event_history_v1`, replayed in source order
  with **one INSERT per Boring CDC `batch_id`**, so its part structure mirrors delivery.
- The naive mapping is what an "obvious" connector does: each event becomes one row of its explicit values.
  `unchanged_toast` becomes `NULL`. A delete becomes `is_deleted = 1` with the key. `version` is a UInt64 that
  is monotonic in source order; the builder justifies the derivation from `(lsn_u64, origin_rank,
  transaction_ordinal, mutation_ordinal)`, and snapshot rows must sort before the WAL changes that follow
  them.
- Self-check: on non-TOAST columns, the control queried with `FINAL` must equal PostgreSQL. If it doesn't,
  the control is wrong. Fix the control; don't report the gap as a finding.
- In the post, the control is described as "the obvious way". It is **not** Estuary (Estuary fills TOAST
  upstream). The README says so.
- *Stretch, only if time remains:* the same control with `REPLICA IDENTITY FULL` on the source. It should keep
  `items`. Measure the extra WAL bytes it costs (`pg_current_wal_lsn` delta for the same mutation phase).

## Typed current-state view (product change: the "so we asked the agent" beat)

- A new **maintenance-only** command (runtime issues no DDL, per `docs/CLICKHOUSE_MODEL.md`). It creates, per
  configured table, a ClickHouse view with **one typed column per relation-contract column**, with the exact
  semantics of `contracts/clickhouse/canonical-query.sql`:
  - live generation selection and the conflict guard;
  - replay dedupe;
  - the latest operation per key;
  - per-column TOAST reconstruction;
  - deleted rows hidden.
- **The views live in a separate ClickHouse database (e.g. `boring_cdc_views`)**, never in `boring_cdc`.
  Fresh inspection there requires exactly the six contract objects, and an extra object blocks acceptance.
  The existing inspection, fingerprint and DDL e2e tests must still pass unchanged.
- Decode from the canonical scalar encoding in `src/m2_pg_value.rs`: int2/int4/int8, numeric, text and varchar,
  bool, float8, date, timestamptz (check the epoch and units in `pg_timestamptz`). Any other type makes view
  generation **refuse** with a clear error, never fall back to a string. Use the base64 variant the writer
  really uses (the Python oracle uses urlsafe).
- Capture epoch and table id: choose between a parameterized view and baking in the values, then regenerate
  on an epoch change. Document the choice.
- Tests:
  - unit tests for the SQL generation and each type decode;
  - a live test where the view equals the existing Python-decoded canonical result and PostgreSQL, on a small
    fixture with a TOAST patch, a delete and a key change, and on the episode 4 run.
- **Agent story:** keep `evidence/article4/agent-story.md` with the exact goal or prompt given, a summary of
  the first output, every failure and correction (including review findings), and anything surprising.
  Redact it: no secrets, tokens or private paths.

## Benchmark and evidence harness

`scripts/e2e/article4_clickhouse.sh` (plus Python helpers), modeled on `article3_bootstrap.sh`.

Moments:

| Moment | How |
|---|---|
| **M1, merges stopped** | `SYSTEM STOP MERGES` on the history and the control **before** the mutation phase. Record the parts count. Watch for the too-many-parts limit. |
| **M2, merge in progress** | `SYSTEM START MERGES` plus `OPTIMIZE TABLE … FINAL` in the background. Query while `system.merges` shows the table. If no merge was observed, record "not observed". |
| **M3, after the merge** | After `OPTIMIZE … FINAL` completes. Plain `OPTIMIZE FINAL` on the history is allowed here (a MergeTree merge removes no rows). `CLEANUP` is not. |

Styles:

| Style | Query |
|---|---|
| S1, plain | `SELECT … FROM bench.orders_rmt WHERE is_deleted = 0` |
| S2, `FINAL` | `SELECT … FROM bench.orders_rmt FINAL` |
| S3, Boring CDC | the typed view |
| S0, raw canonical query | reference only, latency only |

Analyst queries (exact SQL saved in the packet):
- A1 `count() GROUP BY status`
- A2 `sum(amount) GROUP BY status`
- A3 a point lookup by `id`
- A4 `count()` where `items` is NULL or empty

Correctness is compared over the full keyed state `(id, status, amount, md5(items), updated_at)` per style ×
moment against PostgreSQL.

Latency: run with `SYSTEM DROP MARK CACHE` / `DROP UNCOMPRESSED CACHE` before the first run. Record the first
run and the median of 5 warm runs. Record the hardware (this VM) in the packet.

Packet: `evidence/article4/<run-id>/` with
- `workload.json`
- `observation.json` (every metric above)
- `queries.sql`
- `samples/` (raw history row, canonical row, view row)
- `storage.json`
- `timings.json`
- `manifest.json` (git commit, executed argv, image digests, tool versions)
- `README.md`: plain-language results, limits, and "the control is not Estuary"

Schema bonus (Q4): a separate small scenario (10k rows), so a wedge can't spoil the main run. Steps:
1. Add a nullable column `note text`, then write rows.
2. Change a type (`amount numeric → text`), then write rows.

Record `status --json`, the logs (error codes) and whether the view shows the new column. Reuse
`scripts/acceptance/schema_change_live.sh` if it covers this.

## Work split, tracking, gates

- One bead per worker under one `article4` parent: **A, the typed views** (Rust plus tests) and **B, the
  harness** (workload, control, benchmark, schema scenario, packet). They run in separate worktrees off
  `master`. B uses the raw canonical query plus Python decoding until A merges, then switches S3 to the view.
- Builders: gpt-6.2-sol via the codex CLI, one per worktree. Review: Astra (gpt-6.2-astra, read-only) on
  each PR. Fix, then merge.
- The final full run happens on the merged head. CI isn't required for the author's draft. If time remains,
  push it and record the CI run as article 3 did.
- Each PR's gate is the targeted checks only (`cargo test` for the touched modules, the new e2e script, the
  existing ClickHouse inspection, DDL and convergence e2e scripts for A). No workspace-wide matrices.

## Schedule (UTC)

| When (UTC) | What |
|---|---|
| Mon 12-07 22:00 | Plan reviewed and folded. A and B start |
| Tue 12-08 10:00 | A's PR and B's harness with the canonical-query S3 working at probe scale |
| Tue 12-08 16:00 | Reviews folded, both merged |
| Tue 12-08 20:00 | Full run packet done. Results digest written for the author |
| Wed 12-09 07:00 | Author starts writing |

## Risks

1. **Delivery too slow for ~137k events.** Mitigated by the Phase 0 probe and a recorded scale-down.
2. **TOAST not exercised.** Mitigated by `SET STORAGE EXTERNAL` plus a hard gate on the `unchanged_toast` count.
3. **Extra objects in `boring_cdc` break the inspection.** Mitigated by the separate database.
4. **The canonical query or view is very slow or runs out of memory at ~1M history rows.** That is a finding.
   Record it with its settings, and don't tune it away silently.
5. **A type change wedges the connector.** Mitigated by the separate scenario.
6. **Disk** (60 GB free, 83% used). Work dirs go in `/var/tmp` and are removed on exit.
7. **Numeric and timestamptz decode errors.** Mitigated by the self-check against PG.
8. **Too many parts with merges stopped.** Size the batches; record parts counts.

---

## Review folds (Astra review 1, verdict NO-GO → folded 2026-12-07). This section overrides anything above.

1. **Snapshot types (blocker).** The snapshot adapter accepts only non-null `int8` and `text` (`src/m4_initial_load.rs:410`).
   The e2e workload is therefore `public.orders(id int8 PK, status text not null, amount_cents int8 not null, items text not null)`.
   There's no numeric and no timestamptz in the live run. Analyst query A2 becomes `sum(amount_cents)`. Gate both workers early on one
   real snapshot row followed by one delivered update.
2. **No live generation in the product (blocker).** No product code inserts into `generation_selectors_v1`.
   The production promotion controller is bead `boring-cdc-m4-promotion`, still open. Articles 2 and 3 pinned the generation by hand.
   The harness inserts **one fixture selector** for the completed generation, exactly as
   `scripts/e2e/m4_live_journal_convergence.sh:52–56` does. Before any benchmark, it asserts that there is exactly one live generation
   and that a known key comes back from the **unmodified** canonical query. The packet README discloses this as a reader-facing fact
   ("the generation was made live by the test, because the switch doesn't exist yet").
3. **Typed view: SQL generator, not a maintenance DDL command (blocker).** The maintenance role can create views only in `boring_cdc.*`,
   and an extra object there fails inspection. So part A builds a **pure SQL generator** in Rust: a library function, exposed through a
   target that does **not** change the frozen CLI contract (e.g. `examples/` or a separate `src/bin/`). The m1 CLI-contract tests must
   stay unchanged. Given a relation contract, it emits `CREATE VIEW bench.<table>_current …`. The harness applies it with the fixture
   administrator into a `bench` database on the disposable server. It's labeled **experimental, outside the product contract**.
   Types required: `int8`, `int2`, `int4`, `text`/`varchar`, `bool`. Every other type is refused with a clear error, so no
   numeric/date/timestamptz unless the time is spare, and then only with unit tests. `SYSTEM STOP/START MERGES` and plain
   `OPTIMIZE … FINAL` are run by the administrator on the disposable server (precedent: `m4_clickhouse_ddl.sh:49`). `FINAL CLEANUP`
   stays forbidden on the history.
4. **Decode facts (major).**
   - Values are **unpadded URL-safe base64**.
   - Integers and float bits are big-endian.
   - bool is a single byte.
   - text/varchar are raw bytes.
   - numeric is normalized decimal text.
   - date counts days, and timestamptz counts signed microseconds, from 2000-01-01 UTC. Both have infinity sentinels.

   Test `base64URLDecode`, byte reversal and negative values on the pinned 25.8. Resolve cells by `column_id` and state **before**
   decoding: `absent_for_schema`, explicit NULL and explicit empty text are three different things.
5. **Throughput (major).** At 256 rows per snapshot batch, 200k rows means ≥ 782 batches, plus one batch per WAL transaction. Each batch
   costs intent, insert, readback, marker and fsync. A 200k × 3 KB seed (~614 MB) also exceeds the representative config's 200 MB
   concurrent-backfill budget. So:
   - **Probe:** a few thousand full-width rows plus a few representative 500-change transactions. Time bootstrap, capture and delivery
     **separately**.
   - **Catch-up:** end the mutation phase with a terminal source fence (a final marker transaction). "Caught up" means the ClickHouse
     checkpoint is through that fence.
   - **Scale:** choose both phases from measured time, disk and parts counts (target ≤ ~60 minutes total, the backfill budget
     respected, or the test config adjusted and disclosed). Record the chosen scale and why. The post will quote whatever scale was
     actually run.
6. **Prove TOAST per key (major).** On named keys, assert:
   - an explicit predecessor value for `items`;
   - an `unchanged_toast` marker for `items` on the lifecycle updates;
   - the surviving PostgreSQL hash equals the reconstructed value.

   Include one key whose `items` was explicitly edited and then patched. The global marker count stays as an extra gate (> 0).
7. **Fair controls (major).** Two ReplacingMergeTree controls, both `ReplacingMergeTree(version, is_deleted) ORDER BY id`, both fed one
   INSERT per Boring CDC batch:
   - **C-full**: full row images, with unchanged-TOAST values filled from the previous explicit value. This is the state an upstream
     fill gives, as Estuary does. It's the **fair correctness and latency baseline** (S2 = `FINAL` on C-full).
   - **C-naive**: NULL on an unchanged-TOAST patch. It's the TOAST-trap experiment (S2n = `FINAL` on C-naive), labeled as such.

   Common to both controls:
   - `version`: within one epoch and generation, drop replays, then rank by the complete source tuple
     `(lsn_u64, origin_rank, transaction_ordinal, mutation_ordinal, connector_event_id)`. Snapshot rows (rank 0) come before WAL at an
     equal LSN. Document the offline ranking and report parts per table.
   - **S1** (plain `SELECT … WHERE is_deleted = 0` without `FINAL`) is labeled a **stale-read diagnostic**, not a correctness baseline.
8. **Measurements and isolation (minor).**
   - Latency: no cache-drop claims. Report the first observed run and randomized-order warm runs (median of 5).
   - M2: needs a timestamped per-table overlap with `system.merges`, or it's reported as "unobserved".
   - Save one key's before → patch → result beside the analyst SQL.
   - The `REPLICA IDENTITY FULL` stretch is dropped.
   - Q4 reuses the two independent schema-stop cases in `scripts/acceptance/schema_change_live.sh:235–256`.
   - The orchestrator alone writes `.beads/`. `cargo … --locked`. Ports are allocated per run. Timed Docker runs are serialized: B's
     timed full run starts only after A is merged, and A runs no live tests during it.

## Review folds 2 (Astra review 2, NO-GO → folded 2026-12-07). Overrides everything above.

1. **Column order (blocker).** The TOML relation contract is a `BTreeMap` keyed by name (`src/m1_config.rs:79`), while history assigns
   `column_id` by physical position (`src/m2_event_envelope.rs:420`). The view generator maps `column_id → name/type` from the same
   ordered, fingerprinted capture schema the writer uses, **never** from TOML iteration order. Test: two `int8` columns with distinct
   values (`id` vs `amount_cents`) come out under the right names. Test `absent_for_schema` vs explicit NULL in raw history, and NULL vs
   empty text in the view.
2. **Integrity in the view (major).** Before benchmarking or ranking control rows, run both mandatory conflict preflights
   (`selector_conflicts_v1`, `event_identity_conflicts_v1`). On a disposable copy, the generated view must **reject** a conflicting payload
   and an orphan TOAST patch: through `SELECT *`, through `count()` and through a point lookup. The guard must not be optimized away.
3. **Key change without an orphan marker (major).** A key change that leaves an external `items` untouched can produce a marker the decoder
   rejects (`src/m1_decoder.rs:486`). The fixture changes `id` **and** writes a fresh `items` in the same statement. A separate surviving
   key carries the explicit-edit-then-patch TOAST proof.
4. **Probe at two sizes (major).** Each batch performs fingerprint inspections. History readback filters on `batch_id`, which is outside the
   sorting key, so cost may grow with the parts count. Run the probe at two increasing sizes with merges stopped (the M1 setting), time
   the **late** batches and one full S3 scan. Choose the smallest scale that still exercises every case.
5. **No credentials in the packet (major).** Packets store command **templates** and allowlisted settings, never argv with passwords or
   DSNs. The harness uses separate fixture-admin and runtime credentials, and a scanner rejects the packet if it finds secret-looking
   strings, the generated passwords or DSNs.
6. **Minor.**
   - C-full `FINAL` must match PostgreSQL on **every** column, `items` included.
   - Oracle fields: `(id, status, amount_cents, md5(items))`.
   - Q4 reports **capture behavior only** (the schema harness uses an unused ClickHouse endpoint): does capture continue, stop or block,
     with which code, and which operator step is needed. View behavior after a schema change is out of scope.
