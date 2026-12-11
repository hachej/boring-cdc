# Article 5 evidence plan for one capture and two destinations

The last episode asks whether a serving destination and a scheduled file archive can share capture without sharing their delivery failures. The base is Git commit 7e676851. This is a staged implementation of the M5 loops, JSONL segment publication, late bootstrap, and retention contracts. It does not close those milestone beads. Estuary is outside the experiment.

## Questions and measurements

| Scenario | Question | Observations and gates |
| --- | --- | --- |
| S1 · Baseline fan-out | Do both destinations get the same changes from one capture? | One logical slot. Bootstrap, source durable boundary, and delivery time per destination. Slot-retained WAL and local bytes. Both outputs equal the final PostgreSQL oracle. |
| S2 · Outages | Does either destination make progress while the other cannot write? | Stop ClickHouse, then restore it. Independently fault the archive directory or pause its loop, then restore it. Sample every 5 seconds during each outage and recovery. Record each checkpoint, journal head, lag, restart LSN, retained WAL, and journal bytes. Require progress on the healthy side and exact reconciliation after each recovery. |
| S3 · Late add | Can an archive build from the retained baseline and journal while capture keeps running? | Start without the archive enabled and write before attaching it. Record the attach and catch-up times, unchanged capture epoch and slot, unchanged bootstrap records, and snapshot-query counters across attach before taking the oracle. Compare the archived state with PostgreSQL after the terminal fence. |
| S4 · Expired replay | What happens when the history required by an archive is no longer available? | Verify a stalled destination keeps its retention pin. Exercise explicit detach before reclamation. Record the retained floor, limits, effective deletion, refused attach, and recovery command and result. Reconstruct from a fresh supported bootstrap and compare with PostgreSQL. |
| Control · Independent instances | What does the same workload cost when there is no shared capture? | Run two independent instances on the same source, one per destination, with separate slots and journals. Measure both slots' restart LSNs, bytes each retains and the maximum retained-WAL distance. Record decoding counters or sampled walsender CPU, measured over the same workload interval, and local state and output bytes. |

WAL retained by overlapping slots is shared on PostgreSQL disk. Report the maximum distance as well as the per-slot values. Record counters with their units and scope. A zero spill/stream count is not evidence that decoding cost was zero. In the control, wait for both bootstrap baselines before applying the same transactions.

## Workload and fixtures

Use PostgreSQL 17.6 and ClickHouse 25.8.2.29 with the pinned Article 4 images, random host ports, a separate fixture admin and runtime account, and temporary directories on /var/tmp. Create deterministic orders with a bigint key, text status, bigint amount in cents, and text items stored EXTERNAL. Include inserts, status-only updates that preserve TOAST, explicit item replacements, and deletes. Compare keyed id, status, amount_cents, and md5(items) after writes stop. Record mismatched, missing, unexpected, and duplicate keys separately. The last committed transaction writes a unique terminal marker; compare only after the relevant checkpoints cover it.

Start with a snapshot row and a separate mutation in both destinations. Probe a larger seed and representative transaction batches before fixing scale. Use measured bootstrap, delivery, catch-up, and disk growth to choose scales that fit the fixture budgets and a roughly 30-minute cap per scenario. Record the chosen workloads, durations, and reasons. Use BCDC_ARTICLE5_* inputs for scale, outage and deadline knobs and keep the source seed fixed. The same mutation generator drives the point-to-point control.

## Product slices

1. **Shared capture and destination scheduling.** Use a destination identity and checkpoint per enabled sink. Keep the existing ClickHouse adapter, retry semantics, and sole journal-writer mailbox. Generalize the existing supervisor to drive independent destination loops, including when a peer is unavailable. The supported shapes are ClickHouse only, archive only, and both. Preserve existing config behavior by default. Keep destination enablement and fingerprints separate from source capture identity. Report destination progress from its lease and durable checkpoint.
2. **Scheduled JSONL.** Add a live consumer of complete journal ranges using the existing M2 immutable segment intent, safe-path, fsync, rename, and SEGMENT_READY protocol. Flush when the scheduled interval elapses or the byte threshold is reached. Keep the immutable selection and replay pin across a retry. Cover control transactions without emitting user records. Prepare and finish through the existing writer; perform file I/O outside it. Checkpoint only after publication is durable. Reconstruct from checked manifests and readiness markers with source-version ordering, duplicate detection, TOAST preservation, and tombstones. Verify against an independently exported oracle, with no PostgreSQL connection from the archive reader.
3. **Late attach.** Admit an empty archive under the live owner's writer. Bind the operation to the current epoch, table and schema contracts, retained complete anchor and exact start sequence. Register its pin and candidate checkpoint atomically before creating output. Refuse an expired, incomplete, incompatible, or unavailable range without publishing files or creating a destination/checkpoint. Process the retained baseline and subsequent WAL through the same loop. Reader visibility requires a complete baseline and durable publication.
4. **Retention and recovery.** Reuse the automatic GC path and configurable retention settings. Reclaim only old, audited and complete transactions below destination and anchor pins. The requested age-only release of attached consumers conflicts with docs/PLAN.md §10.3. An outage alone preserves the pin. The narrowly scoped S4 test uses confirmed detach to release it, then expires the anchor and proves that a suffix cannot become a complete archive. If a compatible anchor is gone, recovery uses the supported full re-seed path into a fresh state and output root. Record whether pages were reused and how much was physically reclaimed separately from logical bytes. A wall-clock window is subject to pins and disk pressure.

Parquet, archive format migration, object stores, a general promotion/replay CLI, and the complete M5 fault matrix are outside this article. Use only its local filesystem and tested archive reader contract. ClickHouse still needs the fixture generation selector for current-state readback. Disclose it.

## Execution and evidence

| Checkpoint | Proof |
| --- | --- |
| Plan | Commit this file before product changes. Push and open a draft PR. |
| Rust and contract | Verify existing defaults, one-slot setup, per-sink delivery and failure isolation, exact-range retry, crash at publication boundaries, selector/reader integrity, anchor rejection with zero effects, and GC pin safety. Keep the existing CLI/config/storage validators and test suite green. |
| Earliest gate | One real snapshot row followed by one delivered update. Read and verify both destinations before starting timed scenarios. |
| Probe then scenario runs | Use scripts/e2e/article5_fanout.sh and its Python helpers. Serialize timed Docker runs. Keep incomplete or failed attempts with their observed stage and error. Verify every completed packet offline. |

The initial world state is clean on work/article5 at 7e676851. Repository doctor reports the pinned graph in sync. The orchestrator owns tracker mutations. The capture owner, archive publication protocol, and retention calculation are the shared boundaries. Work on those in order with one writer in this worktree. Harness development then consumes their public entry points. Use focused tests before Docker runs and reserve up to 10 GiB of temporary fixture space on the shared volume. Publish only bounded evidence summaries, with no raw databases or unbounded logs.

Each evidence/article5/<run-id>/ packet includes observation.json, README.md, manifest.json, and the run's workload, phase samples and allowlisted command templates. Record the Git and binary revisions, settings, Docker image identities, versions, exact results and limits. Render the README from observation and validate the inventory, hashes, numeric attribution, and credentials offline. Skip unsupported measurements explicitly. Capture source counters before any oracle export that would modify them.

## Claims the measured runs can support

- The measured deployment shared one PostgreSQL slot and one journal, with destination-specific delivery. The control demonstrates a separate Boring CDC capture per destination on this workload.
- Correctness is a comparison at a recorded terminal transaction. Archive segments are a changelog and current state comes from reconstruction.
- Outage independence ends at source and journal resource limits. A retained window does not guarantee recovery beyond those limits.
- A late attach avoids a second source snapshot only with a compatible retained anchor. A fresh recovery snapshot after expiry is a different operation.
- Scope results to the tested release binary, versions, configuration, workload, and local filesystem. Do not claim exactly-once transport, automatic eviction of lagging destinations, production promotion, or parity with Estuary.

## Operator path in the article implementation

The top-level delivery setting defaults to "clickhouse". Set it to "fanout" for the shared pipeline or "archive" for an archive-only process. For either archive path, configure formats = ["jsonl"] in the archive section and prepare a dedicated archive root owned by the connector user at mode 0700. The archive uses schedule_ms and segment_bytes. The byte trigger counts journal payload bytes, and ranges end at a complete source transaction, so segment size can exceed the trigger. Keep the representative Parquet metadata at its existing settings. No Parquet writer runs in this profile.

For late attachment, start in ClickHouse mode with the JSONL settings already present. From the running pipeline's directory, issue the plan against the exact anchor:

~~~sh
boring-cdc archive attach archive --from-anchor <anchor-id> --dry-run --json
boring-cdc archive attach archive --from-anchor <anchor-id> --confirm --confirm-token <plan-token> --json
~~~

Read a fully published archive through its committed SQLite receipts and checked files. The initial local archive lineage uses selector fence 1. The reader freezes one checkpoint for the duration of a read. Supply a JSON array of typed PostgreSQL rows exported after source writes stop and the destination has delivered the terminal transaction. The verifier does not connect to PostgreSQL.

~~~sh
boring-cdc archive verify archive --selector-fence 1 --oracle-manifest <oracle.json> --json
boring-cdc archive reconstruct archive --selector-fence 1 --output <new-file.json>
~~~

For an archive outage, use the dry-run and token-confirmed forms of destination pause archive, then destination resume archive. To relinquish replay, pause first and use the dry-run and token-confirmed forms of destination detach archive. Detach leaves published output available at its last checkpoint and can make unconsumed transactions eligible for generation-safe GC after the window. It does not release a paused archive's pin implicitly.

After an expired-anchor or journal-gap refusal, preserve the old output and state. For a fresh archive recovery, use a new working directory with a distinct SQLite path, root and slot in its config. Keep the same source, table set and publication. Set delivery to "archive", then run:

~~~sh
boring-cdc init --dry-run --json
boring-cdc init --confirm --confirm-token <plan-token> --json
boring-cdc run --bootstrap
~~~

This recovery exports a new snapshot from PostgreSQL and can run alongside the original ClickHouse pipeline. Recheck the new archive against a fresh PostgreSQL oracle and account for the additional slot while both pipelines run. Reattaching to a missing prefix or overwriting the old root is outside this workflow.

The archive profile supports one fixed-schema relation with a bigint replica key and the non-null bigint and text cells supported by the existing snapshot path. The delivery options cover one destination of each kind. SQLite and the archive root together make up the reader state. Filesystem-only readers, multi-generation archive promotion, schema migration, and general destination provisioning remain M5 work. Retained payload reclamation leaves source-transaction metadata and allocated SQLite pages. The packet reports those footprints separately.
