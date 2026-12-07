"""Run the Article 4 gate, two-size probe, or ClickHouse benchmark."""

import argparse
import collections
import contextlib
import datetime as dt
import json
import math
import os
import signal
import sqlite3
import subprocess
import tempfile
import time
from pathlib import Path

from article4_fixture import (
    BACKFILL_BUDGET, CANONICAL, CHUNK_ROWS, CODES, CONFIG, DDL, HISTORY, ITEMS_BYTES,
    PREREQUISITES, STATE_BUDGET, SPOOL_BUDGET, DOCKER_BUDGET, Fixture, check, hardware, seconds, wait_until,
)
from article4_packet import REPO, Packet, sha256, validator
from article4_queries import (
    FULL, NAIVE, ORACLE_SQL, STATUS, canonical, create_controls, digest, history_rows, key,
    matches, oracle_digest, read_oracle, replay_controls, s3_rows, scan_state, scope_and_seed_selector,
    stage_controls, toast_proof,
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
    for index, (kind, sql) in enumerate(transactions, 1):
        check(time.monotonic() - started < fixture.deadlines["mutation_phase_s"], "mutation phase deadline exceeded")
        tx_start = time.monotonic()
        xid = fixture.transact(sql)
        committed = time.monotonic()
        batch = {"kind": kind, "xid": int(xid), "submit_to_commit_s": seconds(committed - tx_start)}
        txs.append(batch)
        boundary = wait_until(lambda: fixture.captured(xid, anchor), fixture.deadlines["mutation_batch_s"],
                              "mutation capture", fixture.alive)
        captured = time.monotonic()
        batch.update(boundary, commit_to_capture_s=seconds(captured - committed))
        checkpoint = wait_until(lambda: fixture.delivered(boundary, anchor), fixture.deadlines["mutation_batch_s"],
                                "ClickHouse checkpoint through the mutation", fixture.alive)
        delivered = time.monotonic()
        batch.update(checkpoint_seq=checkpoint, capture_to_checkpoint_s=seconds(delivered - captured),
                     commit_to_checkpoint_s=seconds(delivered - committed))
        workload = packet.obs["workload"]
        workload["completed_mutation_transactions"] = index
        workload["delivered_mutation_events"] = workload.get("delivered_mutation_events", 0) + batch["event_count"]
        if index % 20 == 0:
            print(f"Delivered {index} of {len(transactions)} mutation transactions.", flush=True)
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


def readback_timings(fixture, batch_ids, packet):
    with fixture.read_journal() as db:
        snapshot_seq = packet.obs["baseline"]["snapshot_complete_seq"]
        last_snapshot = db.execute("""
SELECT intent_id FROM m4_snapshot_batch_intents
WHERE last_snapshot_seq=? AND state='verified'
""", (snapshot_seq,)).fetchone()
    check(last_snapshot is not None, "missing final verified snapshot batch")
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


def predicted_naive_keys(seed, lifecycle):
    edits = lifecycle // 20
    return (set(range(1, lifecycle + 1)) - set(range(2, edits + 2))) | {2, seed}


class HistoryEvidence:
    def __init__(self, packet, keys, expected_fence_key):
        self.packet = packet
        self.keys = keys
        self.named = collections.defaultdict(list)
        self.expected_fence_key = expected_fence_key
        self.fence_rows = 0
        self.toast_count = 0
        self.late_batch_ids = set()
        self.fence = packet.obs["terminal_fence"]
        batches = packet.obs["timings"]["mutation_batches"]
        self.recent = batches[-3:]
        if any(batch["kind"] == "lifecycle" for batch in batches):
            self.recent = [next(batch for batch in reversed(batches) if batch["kind"] == "lifecycle"),
                           *self.recent]

    def stream(self, rows):
        for row in rows:
            k = key(row)
            if k in self.keys:
                self.named[k].append(row)
                if k == 1 and row["origin_rank"] == 0:
                    self.packet.sample("raw", row)
            seq = row["journal_seq"]
            if row["origin_rank"] == 1:
                if seq == self.fence["last_seq"] and k == self.expected_fence_key and row["operation"] == "update":
                    self.fence_rows += 1
                if any(batch["first_seq"] <= seq <= batch["last_seq"] for batch in self.recent):
                    self.late_batch_ids.add(row["batch_id"])
            self.toast_count += sum(c[1] == "unchanged_toast" for c in row["columns"])
            yield row

    def verify(self, oracle):
        obs = self.packet.obs
        obs["unchanged_toast_cells"] = self.toast_count
        gates = obs["gates"]
        gates["checkpoint_through_terminal_fence"] = (
            self.fence["checkpoint_seq"] >= self.fence["last_seq"] and self.fence_rows == 1
        )
        check(gates["checkpoint_through_terminal_fence"], "remote history or checkpoint lacks terminal update")
        toast_proof(self.named, oracle, self.keys, self.packet)


def active_parts(fixture, table):
    database, name = table.split(".")
    return int(fixture.ch_scalar(f"SELECT count() FROM system.parts WHERE active AND "
                                 f"database='{database}' AND table='{name}'"))


def stop_at_baseline(fixture, packet, table, remaining_inserts, limit):
    fixture.ch(f"OPTIMIZE TABLE {table} FINAL")
    fixture.ch(f"SYSTEM STOP MERGES {table}")
    parts = active_parts(fixture, table)
    proof = {"active_parts": parts, "remaining_inserts": remaining_inserts,
             "projected_m1_parts": parts + remaining_inserts, "delay_threshold": limit}
    packet.obs.setdefault("part_preflight", {})[table] = proof
    check(parts == 1 and proof["projected_m1_parts"] < limit,
          f"{table} baseline or projected parts exceed the preflight bound")


def deadline_reference(mode):
    root = REPO / "evidence/article4"
    medium = root / "probe-medium"
    return medium if mode == "full" and (medium / "manifest.json").is_file() else root / "probe-large"


def phase_deadlines(args, transaction_count):
    probe = validator.validate(deadline_reference(args.mode))
    check(probe["mode"] == "probe" and probe["result"] == "pass", "deadline reference must be a passing probe")
    t = {name: float(probe["timings"][name]) for name in (
        "bootstrap_s", "baseline_delivery_s", "s3_full_scan_s", "catch_up_s",
    )}
    seed_ratio = args.rows / probe["workload"]["seed_rows"]
    mutation_ratio = transaction_count / probe["workload"]["mutation_transactions"]
    margin = 3
    return {
        "build_s": 1800,
        "subprocess_s": math.ceil(90 + margin * (t["bootstrap_s"] + t["baseline_delivery_s"]) * seed_ratio),
        "http_s": math.ceil(120 + margin * (t["baseline_delivery_s"] + t["s3_full_scan_s"]) * seed_ratio),
        "bootstrap_s": math.ceil(45 + margin * t["bootstrap_s"] * seed_ratio),
        "baseline_delivery_s": math.ceil(45 + margin * t["baseline_delivery_s"] * seed_ratio),
        "mutation_batch_s": math.ceil(30 + margin * max(float(b["commit_to_checkpoint_s"]) for b in probe["timings"]["mutation_batches"])),
        "mutation_phase_s": math.ceil(60 + margin * t["catch_up_s"] * mutation_ratio),
    }


def run(fixture, packet, args):
    from article4_benchmark import QUERY_SETTINGS, benchmark, collect_profiles, query_failure, storage, verify_view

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
        "connector_total_budget_bytes": STATE_BUDGET, "replay_spool_budget_bytes": SPOOL_BUDGET,
        "docker_free_space_budget_bytes": DOCKER_BUDGET,
        "scale_reason": args.scale_reason,
    })
    stage["stage"] = "disk_preflight"
    fixture.disk_preflight()
    stage["stage"] = "build"
    build = ["cargo", "build", "--locked", "--release", "--bin", "boring-cdc"]
    if args.s3_view == "generated":
        build += ["--example", "article4_views"]
    fixture.command(build,
                    timeout=fixture.deadlines["build_s"])
    packet.manifest["tools"]["binary_sha256"] = sha256(fixture.binary)
    stage["stage"] = "provision"
    fixture.provision()
    stage["stage"] = "seed"
    begin = time.monotonic()
    fixture.seed(args.rows)
    stage["timings"]["seed_s"] = seconds(time.monotonic() - begin)
    stage["stage"] = "initialize"
    fixture.initialize()
    stage["stage"] = "bootstrap"
    started = time.monotonic()
    fixture.start()
    anchor = wait_until(fixture.anchor, fixture.deadlines["bootstrap_s"], "complete bootstrap anchor", fixture.alive)
    anchored = time.monotonic()
    stage["timings"]["bootstrap_s"] = seconds(anchored - started)
    stage["stage"] = "baseline_delivery"
    stage["baseline"] = wait_until(lambda: fixture.baseline(anchor), fixture.deadlines["baseline_delivery_s"],
                                   "verified snapshot and post-copy fence", fixture.alive)
    stage["timings"]["baseline_delivery_s"] = seconds(time.monotonic() - anchored)
    print(f"Bootstrap and baseline delivery completed for {args.rows} rows.", flush=True)
    snapshot = fixture.rows(f"SELECT count() AS rows, uniqExact(canonical_key) AS keys FROM {HISTORY} WHERE origin_rank=0")[0]
    stage["snapshot"] = snapshot
    stage["gates"]["delivered_snapshot"] = snapshot == {"rows": args.rows, "keys": args.rows}
    check(stage["gates"]["delivered_snapshot"], "incorrect remote snapshot row/key count")
    limits_sql = """
SELECT name,value FROM system.merge_tree_settings
WHERE name IN ('parts_to_delay_insert','parts_to_throw_insert','max_parts_in_total')
ORDER BY name
"""
    packet.sql["MergeTree parts limits"] = limits_sql
    limits = {row["name"]: int(row["value"]) for row in fixture.rows(limits_sql)}
    stage["settings"]["merge_tree_parts_limits"] = limits
    stage["stage"] = "baseline_compaction"
    begin = time.monotonic()
    stage["baseline"]["history_parts_before_optimize"] = active_parts(fixture, HISTORY)
    stop_at_baseline(fixture, packet, HISTORY, len(transactions), limits["parts_to_delay_insert"])
    stage["timings"]["baseline_compaction_s"] = seconds(time.monotonic() - begin)
    stage["stage"] = "mutation_and_catch_up"
    mutate(fixture, transactions, anchor, packet)
    fixture.stop_connector()
    stage["connector_exit_after_fence"] = fixture.connector.returncode
    stage["stage"] = "oracle"
    oracle_started = time.monotonic_ns()
    oracle = read_oracle(fixture)
    stage["oracle"] = {"rows": len(oracle), "sha256": oracle_digest(oracle),
                       "read_start_monotonic_ns": oracle_started}
    gates = stage["gates"]
    fence = stage["terminal_fence"]
    gates["oracle_after_terminal_commit"] = oracle_started > fence["commit_monotonic_ns"]
    check(gates["oracle_after_terminal_commit"], "oracle preceded terminal commit")
    stage["stage"] = "canonical_preflight"
    scope, predicate = scope_and_seed_selector(fixture, anchor, packet)
    expected_key = 1 if args.mode == "gate" else args.rows
    tracker = HistoryEvidence(packet, toast_keys, expected_key)
    raw_sample = None
    cross_check_id = "article4-preflight-S0"

    def canonical_rows():
        nonlocal raw_sample
        for row in canonical(fixture, scope, query_id=cross_check_id, **QUERY_SETTINGS):
            if key(row) == 1:
                raw_sample = row
            yield row

    stage["stage"] = "s3_oracle"
    stage["settings"]["query_settings"] = QUERY_SETTINGS
    start = time.monotonic()
    try:
        outcome, _, _, example = scan_state(s3_rows(canonical_rows()), oracle, deleted, sample_key=1)
    except Exception as error:
        record = {"query_id": cross_check_id, "verified": False, "elapsed_s": seconds(time.monotonic() - start),
                  "failure": query_failure(fixture, error)}
        stage["timed_query_results"] = {cross_check_id: record}
        stage["query_failures"] = [cross_check_id]
        try:
            collect_profiles(fixture, packet, stage["timed_query_results"])
        except Exception as profile_error:
            stage["query_profile_failure"] = query_failure(fixture, profile_error)
        raise
    stage["timings"]["s3_full_scan_s"] = seconds(time.monotonic() - start)
    gates["known_key_from_unmodified_canonical"] = raw_sample is not None
    check(gates["known_key_from_unmodified_canonical"], "known key missing from unmodified canonical query")
    packet.sample("canonical", raw_sample)
    packet.sample("decoded", example)
    stage["canonical_correctness"] = outcome
    gates["s3_equals_postgres"] = matches(outcome)
    check(gates["s3_equals_postgres"], "S3 differs from PostgreSQL")
    history = tracker.stream(history_rows(fixture, predicate))
    if args.mode == "gate":
        for _ in history:
            pass
        tracker.verify(oracle)
        stage["stage"] = "generated_view_gate"
        fixture.ch("CREATE DATABASE bench")
        verify_view(fixture, packet, scope, oracle, deleted, outcome, args.s3_view)
        return

    stage["stage"] = "control_replay"
    check(gates["conflict_preflights"], "control replay requires both conflict preflights")
    begin = time.monotonic()
    spool_path = fixture.work / "control-spool.sqlite"
    with contextlib.closing(sqlite3.connect(spool_path)) as spool:
        stage["control_replay"] = stage_controls(spool, history)
        stage["control_replay"]["spool_bytes"] = spool_path.stat().st_size
        check(spool_path.stat().st_size <= SPOOL_BUDGET, "control replay exceeded spool budget")
        tracker.verify(oracle)
        stage["stage"] = "runtime_readback"
        readback_timings(fixture, tracker.late_batch_ids, packet)
        stage["stage"] = "control_replay"
        create_controls(fixture, packet)
        replay_controls(fixture, spool, 0)
        wal_batches = spool.execute("SELECT count(*) FROM batches WHERE origin=1").fetchone()[0]
        for table in (FULL, NAIVE):
            stop_at_baseline(fixture, packet, table, wal_batches, limits["parts_to_delay_insert"])
        replay_controls(fixture, spool, 1)
        stage["timings"]["control_replay_s"] = seconds(time.monotonic() - begin)
        storage(fixture, packet, "M1", len(oracle))
        for table, preflight in stage["part_preflight"].items():
            preflight["m1_parts"] = stage["storage"]["M1"][table]["parts"]
            check(preflight["m1_parts"] < preflight["delay_threshold"],
                  f"{table} M1 parts reached the insert delay threshold")
        predicted = predicted_naive_keys(args.rows, args.lifecycle)
        stage["predicted_naive_items"] = {"key_count": len(predicted), "keys_sha256": digest(sorted(predicted))}
        stage["stage"] = "benchmark"
        begin = time.monotonic()
        benchmark(fixture, packet, scope, oracle, deleted, predicted,
                  lambda signature: spool.execute("SELECT 1 FROM visible WHERE signature=?", (signature,)).fetchone(),
                  args.s3_view)
        stage["timings"]["benchmark_s"] = seconds(time.monotonic() - begin)
        naive_proofs = [item.get("predicted_items_keys_match")
                        for name, item in stage["timed_query_results"].items()
                        if "-S2n-scan-" in name and item["verified"]]
        gates["naive_wrong_items_keys_match"] = bool(naive_proofs) and all(naive_proofs)
        check(gates["naive_wrong_items_keys_match"], "naive wrong-items key set gate failed")


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("gate", "probe", "full"))
    parser.add_argument("--packet", type=Path)
    parser.add_argument("--scale-reason", default="")
    parser.add_argument("--s3-view", choices=("probe-sql", "generated"))
    parser.add_argument("--sizing-probes", type=Path, nargs=2, metavar=("SMALL", "LARGE"))
    args = parser.parse_args()
    args.rows = int(os.getenv("BCDC_ARTICLE4_ROWS", "200000" if args.mode == "full" else "20000"))
    args.lifecycle = int(os.getenv("BCDC_ARTICLE4_LIFECYCLE_KEYS", "40000" if args.mode == "full" else "4000"))
    args.s3_view = args.s3_view or ("probe-sql" if args.mode == "probe" else "generated")
    if args.mode in {"gate", "full"} and args.s3_view != "generated":
        parser.error("gate and full modes require the generated article4_views view")
    args.batch_rows = int(os.getenv("BCDC_ARTICLE4_BATCH_ROWS", "500"))
    if args.mode == "gate":
        args.rows, args.lifecycle, args.batch_rows = 1, 1, 1
    else:
        check(40 <= args.lifecycle < args.rows // 2 and 1 <= args.batch_rows <= 500,
              "scale must leave separate lifecycle, deletion and terminal keys, with batches up to 500 rows")
        check(args.rows * (ITEMS_BYTES + 128) < BACKFILL_BUDGET, "requested seed exceeds the backfill budget")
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


def record_rates_and_projection(obs):
    t = obs["timings"]
    seed = obs["storage"]["postgres_seed"]["rows"]
    events = obs["workload"]["delivered_mutation_events"]
    obs["rates"] = {
        "bootstrap_rows_per_s": round(seed / t["bootstrap_s"], 3),
        "baseline_delivery_rows_per_s": round(seed / t["baseline_delivery_s"], 3),
        "mutation_events_per_s": round(events / t["catch_up_s"], 3),
        "mutation_delivery_wait_events_per_s": round(events / t["delivery_wait_s"], 3),
    }
    if obs["mode"] != "probe" or "benchmark_s" not in t:
        return
    target_rows, target_events = 200_000, 137_004
    row_scale = target_rows / seed
    event_scale = target_events / events
    phases = {
        "PostgreSQL seed": t["seed_s"] * row_scale,
        "Bootstrap": t["bootstrap_s"] * row_scale,
        "Baseline delivery": t["baseline_delivery_s"] * row_scale,
        "Baseline compaction": t["baseline_compaction_s"] * row_scale,
        "Mutation delivery": t["catch_up_s"] * event_scale,
        "Python canonical verification": t["s3_full_scan_s"] * row_scale,
        "Control replay": t["control_replay_s"] * row_scale,
        "Benchmark and query verification": t["benchmark_s"] * row_scale,
    }
    phases["Other fixture work"] = max(0, t["fixture_total_s"] - sum((
        t["seed_s"], t["bootstrap_s"], t["baseline_delivery_s"], t["baseline_compaction_s"],
        t["catch_up_s"], t["s3_full_scan_s"], t["control_replay_s"], t["benchmark_s"],
    ))) * row_scale
    rounded = {name: round(value) for name, value in phases.items()}
    obs["target_projection"] = {"seed_rows": target_rows, "mutation_events": target_events,
                                "phase_s": rounded, "wall_s": sum(rounded.values())}


def main():
    args = arguments()
    os.umask(0o077)
    signal.signal(signal.SIGTERM, interrupt)
    inputs = [p.relative_to(REPO).as_posix() for p in (REPO / "scripts/e2e").glob("article4_*")
              if "schema" not in p.name]
    if args.s3_view == "generated":
        inputs.extend(["examples/article4_views.rs", "src/article4_views.rs"])
    transactions, _, _ = transaction_plan(args.rows, args.lifecycle, args.batch_rows, args.mode)
    deadlines = phase_deadlines(args, len(transactions))
    packet = Packet(args.packet, args.mode, [
        "TMPDIR=/var/tmp BCDC_ARTICLE4_ROWS=<rows> BCDC_ARTICLE4_LIFECYCLE_KEYS=<keys> "
        f"scripts/e2e/article4_clickhouse.sh {args.mode} --packet <path> --s3-view {args.s3_view}"
        + (" --sizing-probes <small> <large> --scale-reason <reason>" if args.sizing_probes else ""),
        "cargo build --locked --release --bin boring-cdc"
        + (" --example article4_views" if args.s3_view == "generated" else ""),
        "boring-cdc init --dry-run --json",
        "boring-cdc init --confirm --confirm-token <redacted> --json",
        "boring-cdc run --bootstrap",
        "psql <fixture SQL>",
        "ClickHouse HTTPS <SQL and scope parameters>",
    ], sorted([*inputs, CONFIG, DDL, CANONICAL, PREREQUISITES, "scripts/validate/article4_packet.py"]))
    packet.obs["hardware_start"] = hardware("/var/tmp")
    if args.mode in {"gate", "full"}:
        packet.obs["report_format"] = 2
    reference = deadline_reference(args.mode)
    packet.obs["settings"] = {"deadlines_s": deadlines, "deadline_reference": reference.name,
                              "deadline_reference_manifest_sha256": sha256(reference / "manifest.json"),
                              "pg_tls": False, "ch_tls": True, "unsafe_local_experiment": True,
                              "build_profile": "release", "merges_stopped_after_baseline": True,
                              "serial_submit_to_checkpoint": True}
    with tempfile.TemporaryDirectory(prefix="article4-", dir="/var/tmp") as tmp:
        fixture = Fixture(Path(tmp), packet, deadlines)
        started = time.monotonic()
        exit_code = 0
        try:
            if args.mode == "full":
                fixture.monitor_docker_starts()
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
            isolated = fixture.finish_docker_monitor()
            if not isolated:
                packet.obs["gates"]["isolated_docker_run"] = False
                exit_code = 1
            elif args.mode == "full":
                packet.obs["gates"]["isolated_docker_run"] = True
            failed_cleanup = fixture.close()
            if failed_cleanup:
                packet.obs["cleanup_failures"] = failed_cleanup
                exit_code = 1
            if fixture.log.exists():
                packet.obs["connector_codes"] = sorted(set(CODES.findall(fixture.log.read_text(errors="replace"))))
            packet.obs["hardware_end"] = hardware("/var/tmp")
            packet.obs["timings"]["fixture_total_s"] = seconds(time.monotonic() - started)
            packet.obs.update(exit_code=exit_code, result="pass" if exit_code == 0 else "fail")
            if args.mode != "gate" and "catch_up_s" in packet.obs["timings"]:
                record_rates_and_projection(packet.obs)
            packet.seal(fixture.sensitive)
    print(f"Article 4 {packet.obs['result']} at {packet.obs['stage']}. Packet {args.packet}", flush=True)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
