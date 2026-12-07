"""Run the Article 4 gate, two-size probe, or ClickHouse benchmark."""

import argparse
import datetime as dt
import os
import signal
import subprocess
import tempfile
import time
from pathlib import Path

from article4_fixture import (
    BACKFILL_BUDGET, CANONICAL, CHUNK_ROWS, CODES, CONFIG, DDL, HISTORY, ITEMS_BYTES,
    PREREQUISITES, Fixture, check, hardware, seconds, wait_until,
)
from article4_packet import REPO, Packet, sha256, validator
from article4_queries import (
    ORACLE_SQL, STATUS, canonical, compare, create_controls, digest, history_rows, key,
    matches, read_oracle, replay_controls, s3_rows, scope_and_seed_selector, toast_proof,
)


def transaction_plan(seed, lifecycle, batch_rows, mode):
    if mode == "gate":
        return [("terminal", "UPDATE public.orders SET status='delivered' WHERE id=1;")], set(), {1: (1, False)}
    edits = lifecycle // 20
    deletes = set(range(seed // 2 + 1, seed // 2 + 1 + lifecycle // 4))
    inserts = lifecycle // 8

    def starts(count):
        return range(1, count + 1, batch_rows)

    transactions = []
    for status in STATUS:
        for lo in starts(lifecycle):
            hi = min(lifecycle, lo + batch_rows - 1)
            transactions.append(("lifecycle", f"UPDATE public.orders SET status='{status}' WHERE id BETWEEN {lo} AND {hi};"))
    for lo in starts(edits):
        hi = min(edits, lo + batch_rows - 1)
        transactions.append(("items_edit", f"""
UPDATE public.orders SET items=CASE WHEN id={edits + 1} THEN ''
 ELSE public.article4_items('edit', id) END WHERE id BETWEEN {lo + 1} AND {hi + 1};
"""))
    transactions.append(("post_edit_patch", "UPDATE public.orders SET amount_cents=amount_cents+1 WHERE id=2;"))
    for lo in starts(len(deletes)):
        first = seed // 2 + lo
        last = min(max(deletes), first + batch_rows - 1)
        transactions.append(("delete", f"DELETE FROM public.orders WHERE id BETWEEN {first} AND {last};"))
    for lo in starts(inserts):
        hi = min(inserts, lo + batch_rows - 1)
        transactions.append(("insert", f"""
INSERT INTO public.orders SELECT id, 'created', id * 17 - 31, public.article4_items('insert', id)
FROM generate_series({seed + lo}, {seed + hi}) AS id;
"""))
    new_key = seed + inserts + 1
    transactions.append(("key_change", f"""
UPDATE public.orders SET id={new_key}, items=public.article4_items('key_change', {new_key})
WHERE id={lifecycle + 1};
"""))
    transactions.append(("terminal", f"UPDATE public.orders SET status='fence' WHERE id={seed};"))
    return transactions, deletes | {lifecycle + 1}, {1: (3, False), 2: (4, True)}


def mutate(fixture, transactions, anchor, packet):
    started = time.monotonic()
    txs = packet.obs["timings"]["mutation_batches"] = []
    for kind, sql in transactions:
        tx_start = time.monotonic()
        xid = fixture.transact(sql)
        committed = time.monotonic()
        batch = {"kind": kind, "xid": int(xid), "submit_to_commit_s": seconds(committed - tx_start)}
        txs.append(batch)
        boundary = wait_until(lambda: fixture.captured(xid, anchor), fixture.timeout,
                              "mutation capture", fixture.alive)
        captured = time.monotonic()
        batch.update(boundary, commit_to_capture_s=seconds(captured - committed))
        checkpoint = wait_until(lambda: fixture.delivered(boundary, anchor), fixture.timeout,
                                "ClickHouse checkpoint through the mutation", fixture.alive)
        delivered = time.monotonic()
        batch.update(checkpoint_seq=checkpoint, capture_to_checkpoint_s=seconds(delivered - captured),
                     commit_to_checkpoint_s=seconds(delivered - committed))
    packet.obs["timings"].update(
        capture_s=seconds(captured - started), catch_up_s=seconds(delivered - started),
        delivery_tail_s=seconds(delivered - captured),
        source_commit_wait_s=seconds(sum(batch["submit_to_commit_s"] for batch in txs)),
        capture_wait_s=seconds(sum(batch["commit_to_capture_s"] for batch in txs)),
        delivery_wait_s=seconds(sum(batch["capture_to_checkpoint_s"] for batch in txs)),
        mutation_events_per_s=round(sum(tx["event_count"] for tx in txs) / (delivered - started), 3),
    )
    packet.obs["terminal_fence"] = {
        "xid": int(xid), "end_lsn": boundary["end_lsn"], "last_seq": boundary["last_seq"],
        "checkpoint_seq": checkpoint, "commit_monotonic_ns": round(committed * 1e9),
    }


def readback_timings(fixture, history, packet):
    batches = packet.obs["timings"]["mutation_batches"]
    late_lifecycle = next(batch for batch in reversed(batches) if batch["kind"] == "lifecycle")
    recent = [late_lifecycle, *batches[-3:]]
    with fixture.read_journal() as db:
        snapshot_seq = packet.obs["baseline"]["snapshot_complete_seq"]
        last_snapshot = db.execute("""
SELECT intent_id FROM m4_snapshot_batch_intents
WHERE last_snapshot_seq=? AND state='verified'
""", (snapshot_seq,)).fetchone()
    check(last_snapshot is not None, "missing final verified snapshot batch")
    batch_ids = {row["batch_id"] for row in history
                 if any(batch["first_seq"] <= row["journal_seq"] <= batch["last_seq"] for batch in recent)}
    batch_ids.add(last_snapshot[0])
    fixture.ch("SYSTEM FLUSH LOGS")
    readback_sql = """
SELECT event_time_microseconds,query_duration_ms,read_rows,read_bytes,result_rows,query
FROM system.query_log
WHERE type='QueryFinish' AND initial_user='boring_cdc_runtime' AND query_kind='Select'
  AND positionCaseInsensitive(query,'FROM boring_cdc.event_history_v1 WHERE')>0
  AND positionCaseInsensitive(query,'AND batch_id =')>0
ORDER BY event_time_microseconds
"""
    packet.sql["Runtime readback log sample (query text used only to match batch IDs)"] = readback_sql
    samples = []
    for row in fixture.rows(readback_sql):
        query = row.pop("query")
        for batch_id in batch_ids:
            if batch_id in query:
                samples.append({**row, "batch_id": batch_id, "phase":
                                "snapshot" if batch_id == last_snapshot[0] else "wal"})
    packet.obs["timings"]["late_history_readbacks"] = samples
    check({s["batch_id"] for s in samples} == batch_ids, "missing runtime query-log readbacks for late batches")


def run(fixture, packet, args):
    stage = packet.obs
    transactions, deleted, toast_keys = transaction_plan(args.rows, args.lifecycle, args.batch_rows, args.mode)
    packet.sql["PostgreSQL oracle, after terminal commit"] = ORACLE_SQL
    for i, (kind, sql) in enumerate(transactions, 1):
        packet.sql[f"PostgreSQL transaction {i}, {kind}"] = (
            f"BEGIN;\n{sql.strip()}\nSELECT pg_current_xact_id()::text;\nCOMMIT;"
        )
    stage["workload"].update({
        "seed": "workload-v4-orders", "seed_rows": args.rows, "items_bytes": ITEMS_BYTES,
        "lifecycle_keys": args.lifecycle, "max_transaction_rows": args.batch_rows,
        "planned_deleted_keys": sorted(deleted), "mutation_transactions": len(transactions),
        "snapshot_chunk_rows": CHUNK_ROWS, "concurrent_backfill_budget_bytes": BACKFILL_BUDGET,
        "scale_reason": args.scale_reason,
    })
    stage["stage"] = "build"
    fixture.command(["cargo", "build", "--locked", "--release", "--bin", "boring-cdc"], timeout=1800)
    packet.manifest["tools"]["binary_sha256"] = sha256(fixture.binary)
    stage["stage"] = "provision"
    fixture.provision()
    stage["stage"] = "seed"
    fixture.seed(args.rows)
    stage["stage"] = "initialize"
    fixture.initialize()
    stage["stage"] = "bootstrap"
    started = time.monotonic()
    fixture.start()
    anchor = wait_until(fixture.anchor, args.timeout, "complete bootstrap anchor", fixture.alive)
    anchored = time.monotonic()
    stage["timings"]["bootstrap_s"] = seconds(anchored - started)
    stage["stage"] = "baseline_delivery"
    stage["baseline"] = wait_until(lambda: fixture.baseline(anchor), args.timeout,
                                   "verified snapshot and post-copy fence", fixture.alive)
    stage["timings"]["baseline_delivery_s"] = seconds(time.monotonic() - anchored)
    snapshot = fixture.rows(f"SELECT count() AS rows, uniqExact(canonical_key) AS keys FROM {HISTORY} WHERE origin_rank=0")[0]
    stage["snapshot"] = snapshot
    stage["gates"]["delivered_snapshot"] = snapshot == {"rows": args.rows, "keys": args.rows}
    check(stage["gates"]["delivered_snapshot"], "incorrect remote snapshot row/key count")
    if args.mode != "gate":
        create_controls(fixture, packet)
    stage["stage"] = "mutation_and_catch_up"
    mutate(fixture, transactions, anchor, packet)
    fixture.stop_connector()
    stage["connector_exit_after_fence"] = fixture.connector.returncode
    stage["stage"] = "oracle"
    oracle_started = time.monotonic_ns()
    oracle = read_oracle(fixture)
    stage["oracle"] = {"rows": len(oracle), "sha256": digest([(key, *row) for key, row in sorted(oracle.items())]),
                       "read_start_monotonic_ns": oracle_started}
    gates = stage["gates"]
    fence = stage["terminal_fence"]
    gates["oracle_after_terminal_commit"] = oracle_started > fence["commit_monotonic_ns"]
    check(gates["oracle_after_terminal_commit"], "oracle preceded terminal commit")
    stage["stage"] = "canonical_preflight"
    scope, predicate = scope_and_seed_selector(fixture, anchor, packet)
    history = history_rows(fixture, predicate)
    expected_key = 1 if args.mode == "gate" else args.rows
    fence_rows = [row for row in history if row["journal_seq"] == fence["last_seq"]
                  and row["origin_rank"] == 1 and key(row) == expected_key and row["operation"] == "update"]
    gates["checkpoint_through_terminal_fence"] = fence["checkpoint_seq"] >= fence["last_seq"] and len(fence_rows) == 1
    check(gates["checkpoint_through_terminal_fence"], "remote history or checkpoint lacks terminal update")
    raw = canonical(fixture, scope)
    known = next((row for row in raw if key(row) == 1), None)
    gates["known_key_from_unmodified_canonical"] = known is not None
    check(known is not None, "known key missing from unmodified canonical query")
    packet.sample("raw", next(row for row in history if key(row) == 1 and row["origin_rank"] == 0))
    packet.sample("canonical", known)
    stage["stage"] = "s3_oracle"
    start = time.monotonic()
    state = s3_rows(fixture, scope)
    stage["timings"]["s3_full_scan_s"] = seconds(time.monotonic() - start)
    check(bool(state), "empty decoded state")
    packet.sample("decoded", next(row for row in state if row["id"] == 1))
    outcome = stage["canonical_correctness"] = compare(state, oracle, deleted)
    gates["s3_equals_postgres"] = matches(outcome)
    check(gates["s3_equals_postgres"], "S3 differs from PostgreSQL")
    stage["stage"] = "toast_proof"
    toast_proof(history, oracle, state, toast_keys, packet)
    if args.mode == "gate":
        return

    from article4_benchmark import benchmark, storage

    stage["stage"] = "runtime_readback"
    readback_timings(fixture, history, packet)
    stage["stage"] = "control_replay"
    check(gates["conflict_preflights"], "control replay requires both conflict preflights")
    stage["control_replay"] = replay_controls(fixture, history)
    limits_sql = """
SELECT name,value FROM system.merge_tree_settings
WHERE name IN ('parts_to_delay_insert','parts_to_throw_insert','max_parts_in_total')
ORDER BY name
"""
    packet.sql["MergeTree parts limits"] = limits_sql
    stage["settings"]["merge_tree_parts_limits"] = {
        row["name"]: int(row["value"]) for row in fixture.rows(limits_sql)
    }
    storage(fixture, packet, "M1", len(oracle))
    stage["stage"] = "benchmark"
    benchmark(fixture, packet, scope, oracle, deleted, probe=args.mode == "probe")


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("gate", "probe", "full"))
    parser.add_argument("--packet", type=Path)
    parser.add_argument("--scale-reason", default="")
    parser.add_argument("--sizing-probes", type=Path, nargs=2, metavar=("SMALL", "LARGE"))
    args = parser.parse_args()
    args.rows = int(os.getenv("BCDC_ARTICLE4_ROWS", "4096"))
    args.lifecycle = int(os.getenv("BCDC_ARTICLE4_LIFECYCLE_KEYS", "1000"))
    args.batch_rows = int(os.getenv("BCDC_ARTICLE4_BATCH_ROWS", "500"))
    args.timeout = int(os.getenv("BCDC_ARTICLE4_WAIT_SECONDS", "120"))
    if args.mode == "gate":
        args.rows, args.lifecycle, args.batch_rows = 1, 1, 1
    else:
        check(40 <= args.lifecycle < args.rows // 2 and 1 <= args.batch_rows <= 500,
              "scale must leave separate lifecycle, deletion and terminal keys, with batches up to 500 rows")
        check(args.rows * (ITEMS_BYTES + 128) < BACKFILL_BUDGET, "requested seed exceeds the backfill budget")
    check(args.timeout > 0, "wait must be positive")
    run_id = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ") + f"-{args.mode}-{os.getpid()}"
    args.packet = (args.packet or Path("evidence/article4") / run_id).resolve()
    return args


def sizing_evidence(paths, args):
    summaries = []
    for path in paths:
        obs = validator.validate(path)
        check(obs["mode"] == "probe" and obs["result"] == "pass", "sizing requires passing probes")
        seed_rows = obs["workload"]["seed_rows"]
        keys = obs["workload"]["lifecycle_keys"]
        m1 = obs["storage"]["M1"]
        timings = obs["timings"]
        summaries.append({
            "packet": path.name, "manifest_sha256": sha256(path / "manifest.json"),
            "seed_rows": seed_rows, "lifecycle_keys": keys,
            **{name: float(timings[name]) for name in (
                "bootstrap_s", "baseline_delivery_s", "catch_up_s", "capture_wait_s",
                "delivery_wait_s", "s3_full_scan_s",
            )},
            "postgres_seed_bytes": obs["storage"]["postgres_seed"]["bytes"],
            "connector_allocated_bytes": m1["connector_allocated_bytes"],
            "history_bytes": m1[HISTORY]["bytes"], "history_parts": m1[HISTORY]["parts"],
            "free_bytes": obs["hardware_start"]["free_bytes"],
        })
    check(summaries[0]["seed_rows"] < summaries[1]["seed_rows"]
          and summaries[0]["lifecycle_keys"] < summaries[1]["lifecycle_keys"],
          "sizing probes must increase in seed rows and mutation scale")
    return {"selected_seed_rows": args.rows, "selected_lifecycle_keys": args.lifecycle, "probes": summaries}


def interrupt(signum, _frame):
    raise InterruptedError(f"received signal {signum}")


def main():
    args = arguments()
    os.umask(0o077)
    signal.signal(signal.SIGTERM, interrupt)
    inputs = [p.relative_to(REPO).as_posix() for p in (REPO / "scripts/e2e").glob("article4_*")
              if "schema" not in p.name]
    packet = Packet(args.packet, args.mode, [
        "TMPDIR=/var/tmp BCDC_ARTICLE4_ROWS=<rows> BCDC_ARTICLE4_LIFECYCLE_KEYS=<keys> "
        f"scripts/e2e/article4_clickhouse.sh {args.mode} --packet <path>"
        + (" --sizing-probes <small> <large> --scale-reason <reason>" if args.sizing_probes else ""),
        "cargo build --locked --release --bin boring-cdc",
        "boring-cdc init --dry-run --json",
        "boring-cdc init --confirm --confirm-token <redacted> --json",
        "boring-cdc run --bootstrap",
        "psql <fixture SQL>",
        "ClickHouse HTTPS <SQL and scope parameters>",
    ], sorted([*inputs, CONFIG, DDL, CANONICAL, PREREQUISITES, "scripts/validate/article4_packet.py"]))
    packet.obs["hardware_start"] = hardware("/var/tmp")
    packet.obs["settings"] = {"timeout_s": args.timeout, "pg_tls": False, "ch_tls": True,
                              "unsafe_local_experiment": True, "build_profile": "release",
                              "merges_stopped_before_seed": True, "serial_submit_to_checkpoint": True}
    with tempfile.TemporaryDirectory(prefix="article4-", dir="/var/tmp") as tmp:
        fixture = Fixture(Path(tmp), packet, args.timeout)
        started = time.monotonic()
        exit_code = 0
        try:
            packet.obs["stage"] = "sizing"
            if args.sizing_probes:
                packet.obs["sizing"] = sizing_evidence(args.sizing_probes, args)
            run(fixture, packet, args)
            packet.obs["stage"] = "complete"
        except (Exception, KeyboardInterrupt) as error:
            exit_code = 1
            if isinstance(error, subprocess.TimeoutExpired):
                message = "subprocess exceeded its deadline"
            else:
                message = fixture.redact(str(error))
            packet.obs["failure"] = {"type": type(error).__name__, "detail": message}
            print(f"{packet.obs['stage']}: {message}", flush=True)
        finally:
            failed_cleanup = fixture.close()
            if failed_cleanup:
                packet.obs["cleanup_failures"] = failed_cleanup
                exit_code = 1
            if fixture.log.exists():
                packet.obs["connector_codes"] = sorted(set(CODES.findall(fixture.log.read_text(errors="replace"))))
            packet.obs["hardware_end"] = hardware("/var/tmp")
            packet.obs["timings"]["fixture_total_s"] = seconds(time.monotonic() - started)
            packet.obs.update(exit_code=exit_code, result="pass" if exit_code == 0 else "fail")
            packet.seal(fixture.sensitive)
    print(f"Article 4 {packet.obs['result']} at {packet.obs['stage']}. Packet {args.packet}", flush=True)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
