"""Measure one capture feeding ClickHouse and a scheduled JSONL archive."""

import argparse
import hashlib
import json
import os
import re
import signal
import sys
import tempfile
import time
from pathlib import Path

from article4_fixture import (
    BACKFILL_BUDGET, CANONICAL, CODES, CONFIG, DDL, ITEMS_BYTES, PREREQUISITES, REPO, STATE_BUDGET,
    check, hardware, seconds, wait_until,
)
from article4_queries import canonical, matches, read_oracle, scan_state, scope_and_seed_selector, s3_rows
from article5_fixture import FanoutFixture, ORACLE_SQL, SLOTS_SQL, SNAPSHOT_COUNTER_SQL

sys.path.insert(0, str(REPO))
from scripts.validate import article5_packet as validator  # noqa: E402


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


class Packet:
    def __init__(self, path, scenario, rows, args):
        self.path = path
        path.mkdir(parents=True)
        self.obs = {
            "scenario": scenario, "stage": "provisioning", "scale_reason": args.scale_reason,
            "workload": {"requested_seed_rows": rows, "items_width": ITEMS_BYTES,
                         "transactions": [], "seed": "workload-v4-orders",
                         "schedule_ms": args.schedule_ms, "segment_bytes": args.segment_bytes,
                         "window_ms": args.window_ms, "outage_s": args.outage_s,
                         "max_rows_per_transaction": args.batch,
                         "backfill_budget_bytes": BACKFILL_BUDGET, "connector_state_budget_bytes": STATE_BUDGET},
            "timings": {}, "correctness": {}, "source": {}, "local_bytes": {}, "storage": {}, "gates": {},
        }
        self.sql = {"Source slots and decoding": SLOTS_SQL, "Source snapshot query counts": SNAPSHOT_COUNTER_SQL,
                    "PostgreSQL typed archive oracle": ORACLE_SQL}
        paths = [CONFIG, DDL, CANONICAL, PREREQUISITES, "scripts/e2e/article4_fixture.py",
                 "scripts/e2e/article4_queries.py", "scripts/e2e/article5_fanout.sh",
                 "scripts/e2e/article5_fanout.py", "scripts/e2e/article5_fixture.py", "scripts/validate/article5_packet.py"]
        self.manifest = {
            "input_sha256": {p: sha(REPO / p) for p in paths},
            "command_templates": [
                "cargo build --locked --release --bin boring-cdc",
                "BCDC_ARTICLE5_ROWS=<rows> scripts/e2e/article5_fanout.sh <scenario> --packet <path>",
                "boring-cdc init --dry-run --json",
                "boring-cdc init --confirm --confirm-token <redacted> --json",
                "boring-cdc run --bootstrap",
                "boring-cdc archive attach archive --from-anchor <anchor> --dry-run --json",
                "boring-cdc archive attach archive --from-anchor <anchor> --confirm --confirm-token <redacted> --json",
                "boring-cdc destination <pause|resume|detach> archive <dry-run-or-confirm> --json",
                "boring-cdc archive verify archive --selector-fence 1 --oracle-manifest <oracle> --json",
                "docker stop --time 2 <clickhouse>",
                "docker start <clickhouse>",
            ],
            "images": {}, "tools": {},
        }

    def gate(self, name, condition):
        self.obs["gates"][name] = bool(condition)
        check(condition, name)

    def seal(self, secrets):
        (self.path / "queries.sql").write_text("\n\n".join(f"-- {name}\n{sql.strip()}" for name, sql in self.sql.items()) + "\n")
        (self.path / "observation.json").write_text(json.dumps(self.obs, indent=2, sort_keys=True) + "\n")
        stored = json.loads((self.path / "observation.json").read_text())
        (self.path / "README.md").write_bytes(validator.render(stored).encode())
        paths = validator.inventory(self.path)
        validator.scan(paths, secrets)
        self.manifest["files"] = {name: sha(path) for name, path in paths.items()}
        (self.path / "manifest.json").write_text(json.dumps(self.manifest, indent=2, sort_keys=True) + "\n")
        validator.validate(self.path, secrets)


def bootstrap(fixture, packet, label, args):
    packet.obs["stage"] = f"{label} bootstrap"
    started = time.monotonic()
    fixture.start()
    anchor = wait_until(fixture.anchor, args.timeout, f"{label} complete anchor", fixture.alive)
    packet.obs["timings"][f"{label} bootstrap"] = seconds(time.monotonic() - started)
    started = time.monotonic()
    waits = {"clickhouse": lambda: fixture.baseline(anchor),
             "archive": lambda: fixture.checkpoint_for("archive")}
    pending = tuple(waits) if fixture.mode == "fanout" else (fixture.mode,)
    pending = list(pending)
    while pending:
        for destination in pending[:]:
            if (point := waits[destination]()) and (destination == "clickhouse" or point >= anchor["post_copy_fence_seq"]):
                packet.obs["timings"][f"{label} {destination} baseline delivery"] = seconds(time.monotonic() - started)
                pending.remove(destination)
        fixture.alive()
        check(time.monotonic()-started < args.timeout, f"timed out waiting for {label} {pending} baseline delivery")
        if pending:
            time.sleep(0.05)
    return anchor


def transaction(fixture, anchor, packet, label, sql, args):
    started = time.monotonic()
    packet.sql[label] = sql
    xid = fixture.transact(sql)
    committed = time.monotonic()
    boundary = wait_until(lambda: fixture.captured(xid, anchor), args.timeout, f"{label} durable capture", fixture.alive)
    packet.obs["workload"]["transactions"].append(
        dict(label=label, source_commit_s=seconds(committed-started),
             capture_after_commit_s=seconds(time.monotonic()-committed), **boundary))
    return xid, boundary, committed


def workload(fixture, anchor, packet, args, label="workload"):
    rows = args.rows
    if not args.gate:
        lifecycle = max(1, rows // 4)
        for status in ("paid", "shipped", "delivered"):
            for first in range(1, lifecycle + 1, args.batch):
                last = min(lifecycle, first + args.batch - 1)
                transaction(fixture, anchor, packet, f"{label} {status} {first}",
                            f"UPDATE orders SET status='{status}' WHERE id BETWEEN {first} AND {last};", args)
        edited = min(rows, max(1, min(args.batch, rows // 10)))
        transaction(fixture, anchor, packet, f"{label} edit items",
                    f"UPDATE orders SET items=public.article4_items('edit',id) WHERE id BETWEEN 1 AND {edited};", args)
        if rows > 2:
            count = max(1, min(args.batch, rows // 10))
            transaction(fixture, anchor, packet, f"{label} delete",
                        f"DELETE FROM orders WHERE id>{rows-count};", args)
        count = max(1, min(args.batch, rows // 10))
        transaction(fixture, anchor, packet, f"{label} insert", f"""
INSERT INTO orders SELECT id,'created',id*29,public.article4_items('insert',id)
FROM generate_series({rows+1},{rows+count}) AS id;
""", args)
    return transaction(fixture, anchor, packet, f"{label} terminal", "UPDATE orders SET status='terminal' WHERE id=1;", args)


def await_deliveries(deliveries, packet, args, committed, phase):
    waiting = list(deliveries)
    while waiting:
        for entry in waiting[:]:
            fixture, destination, sequence = entry
            fixture.alive()
            point = fixture.checkpoint_for(destination)
            if point is not None and point >= sequence:
                packet.obs["timings"][f"{phase} {destination}"] = seconds(time.monotonic() - committed)
                waiting.remove(entry)
        check(time.monotonic()-committed < args.timeout, f"terminal delivery timed out for {[d for _, d, _ in waiting]}")
        if waiting:
            time.sleep(0.05)


def verify(fixture, packet, scope, archive, label):
    packet.obs["stage"] = f"{label} oracle"
    pg = read_oracle(fixture)
    if scope is not None:
        ch, _, _, _ = scan_state(s3_rows(canonical(fixture, scope)), pg, set())
        packet.obs["correctness"][f"{label} ClickHouse"] = {
            "rows": ch["rows"], "missing": ch["missing_keys"], "extra": ch["extra_keys"],
            "wrong": ch["wrong_non_toast"] + ch["wrong_items"], "duplicates": ch["duplicate_rows"],
            "state_sha256": ch["state_sha256"],
        }
        packet.gate(f"{label} ClickHouse matches PostgreSQL", matches(ch))
        history = fixture.rows("""
SELECT count() AS physical_rows, uniqExact(connector_event_id) AS unique_events
FROM boring_cdc.event_history_v1
""")[0]
        history["duplicate_events"] = history["physical_rows"] - history["unique_events"]
        packet.obs.setdefault("clickhouse_history", {})[label] = history
    if archive is not None:
        path = archive.run_dir / "oracle.json"
        path.write_text(fixture.pg(ORACLE_SQL) + "\n")
        result = json.loads(archive.cli("archive", "verify", "archive", "--selector-fence", "1",
                                        "--oracle-manifest", str(path), "--json"))["data"]
        cmp = result["verification"]
        packet.obs["correctness"][f"{label} archive"] = {
            "rows": cmp["reconstructed_rows"], "missing": cmp["missing_keys"], "extra": cmp["extra_keys"],
            "wrong": cmp["wrong_rows"], "duplicates": result["duplicate_events"],
            "state_sha256": cmp["reconstructed_sha256"], "oracle_sha256": cmp["oracle_sha256"],
            "journal_events": result["journal_events"], "snapshot_rows": result["snapshot_rows"],
        }
        packet.gate(f"{label} archive matches PostgreSQL", cmp["matches"] and cmp["oracle_rows"] == len(pg))


def outage(fixture, anchor, packet, args, offline):
    online = "archive" if offline == "clickhouse" else "clickhouse"
    packet.obs["stage"] = f"{offline} outage"
    operators = packet.obs.setdefault("operator_steps", [])
    if offline == "clickhouse":
        before_port = int(fixture.docker("port", fixture.ch_name, "8443/tcp").rsplit(":", 1)[1])
        fixture.docker("stop", "--time", "2", fixture.ch_name)
        operators.append("docker stop ClickHouse")
    else:
        operators.append(fixture.operator("destination", "pause", "archive"))
    started = time.monotonic()
    samples = [fixture.sample(started)]
    packet.obs.setdefault("outage_samples", {})[offline] = samples
    _, boundary, _ = transaction(
        fixture, anchor, packet, f"{offline} outage mutation",
        f"UPDATE orders SET status='{online}_continued' WHERE id BETWEEN 1 AND {min(args.rows, args.batch)};",
        args,
    )
    for second in range(5, args.outage_s + 1, 5):
        time.sleep(max(0, started + second - time.monotonic()))
        samples.append(fixture.sample(started))
    packet.gate(f"{online} delivered while {offline} was unavailable", samples[-1][online] >= boundary["last_seq"])
    packet.gate(f"{offline} checkpoint held", all(item[offline] == samples[0][offline] for item in samples))
    packet.gate(f"{offline} outage kept one slot", fixture.measure_source()["slot_count"] == 1)
    restored = time.monotonic()
    if offline == "clickhouse":
        fixture.docker("start", fixture.ch_name)
        operators.append("docker start ClickHouse")
        after_port = int(fixture.docker("port", fixture.ch_name, "8443/tcp").rsplit(":", 1)[1])
        packet.obs["clickhouse_restart_port"] = {"before": before_port, "after": after_port}
        packet.gate("ClickHouse restarted on the configured port", after_port == before_port)
    else:
        operators.append(fixture.operator("destination", "resume", "archive"))
    await_deliveries([(fixture, offline, boundary["last_seq"])], packet, args, restored, "catch-up after outage")


def late_attach(fixture, anchor, packet, args, boundary):
    packet.obs["stage"] = "late attach"
    before = fixture.snapshot_proof()
    packet.gate("source snapshot query measurement has a positive control",
                sum(row["calls"] for row in before["source_query_stats"]) > 0)
    with fixture.read_journal() as db:
        no_archive, = db.execute("SELECT NOT EXISTS(SELECT 1 FROM destinations WHERE kind='archive')").fetchone()
    packet.gate("archive was absent when the workload ran", no_archive == 1)
    started = time.monotonic()
    code = fixture.operator("archive", "attach", "archive", "--from-anchor", anchor["anchor_id"])
    applied = time.monotonic()
    fixture.wait_boundary("archive", boundary["last_seq"], args.timeout)
    packet.obs["timings"]["archive late attachment"] = seconds(applied-started)
    packet.obs["timings"]["archive replay after attachment"] = seconds(time.monotonic()-applied)
    after = fixture.snapshot_proof()
    packet.obs["late_attach"] = {"code": code, "before": before, "after": after,
                                "queries_before": sum(row["calls"] for row in before["source_query_stats"]),
                                "queries_after": sum(row["calls"] for row in after["source_query_stats"])}
    packet.gate("late attach used the existing capture and source snapshot", before == after)


def expired_replay(fixture, anchor, packet, args):
    packet.obs["stage"] = "expiry and detach"
    operators = packet.obs.setdefault("operator_steps", [])
    operators.append(fixture.operator("destination", "pause", "archive"))
    pinned = fixture.checkpoint_for("archive")
    _, boundary, _ = transaction(fixture, anchor, packet, "expired archive mutation",
                                 "UPDATE orders SET status='expired_replay' WHERE id=1;", args)
    fixture.wait_boundary("clickhouse", boundary["last_seq"], args.timeout)
    before = fixture.retained()
    time.sleep(args.window_ms / 1000 + 2)
    blocked = fixture.retained()
    with fixture.read_journal() as db:
        retained, = db.execute("SELECT count(*) FROM journal_events WHERE journal_seq BETWEEN ? AND ?",
                               (boundary["first_seq"], boundary["last_seq"])).fetchone()
    packet.gate("paused archive retained its unconsumed transaction",
                fixture.checkpoint_for("archive") == pinned and retained == boundary["event_count"])
    operators.append(fixture.operator("destination", "detach", "archive"))

    def reclaimed():
        stats = fixture.retained()
        if stats["removed_transactions"] > blocked["removed_transactions"] and (
            stats["first_seq"] is None or stats["first_seq"] > boundary["last_seq"]
        ):
            return stats
        return None

    after = wait_until(reclaimed, args.timeout, "journal collection past detached archive", fixture.alive)
    with fixture.read_journal() as db:
        pruned, = db.execute("SELECT state FROM source_transactions WHERE last_seq=?", (boundary["last_seq"],)).fetchone()
    packet.gate("confirmed detach made the complete transaction reclaimable", pruned == "gc_removed")
    root = fixture.run_dir / "archive/root"

    def effects():
        with fixture.read_journal() as db:
            counts = {name: db.execute(f"SELECT count(*) FROM {name}").fetchone()[0] for name in (
                "destinations", "archive_generations", "archive_segments", "operator_command_requests")}
        files = sorted(path.relative_to(root).as_posix() for path in root.rglob("*"))
        return counts, files

    pre_refusal = effects()
    refusal = None
    try:
        fixture.cli("archive", "attach", "archive", "--from-anchor", anchor["anchor_id"], "--dry-run", "--json")
    except RuntimeError as error:
        refusal = re.search(r"M5_ARCHIVE_(REPLAY_WINDOW_EXPIRED|JOURNAL_GAP)", str(error))
    packet.gate("expired attach was explicitly refused without destination or file effects",
                refusal is not None and pre_refusal == effects())
    packet.obs["retention"] = {
        "window_ms": args.window_ms, "archive_paused_checkpoint": pinned,
        "workload_boundary": boundary["last_seq"], "before": before, "while_pinned": blocked, "after": after,
        "pinned_transaction_events": retained, "transaction_state_after_gc": pruned,
        "before_payload_bytes": blocked["payload_bytes"], "after_payload_bytes": after["payload_bytes"],
        "refusal_code": refusal.group(0), "refusal_side_effects": False,
    }
    return boundary


def collect_storage(fixture, peer, packet):
    for instance in (fixture, peer):
        if instance is None:
            continue
        packet.obs["local_bytes"].update({
            f"{instance.run_dir.name} SQLite files": instance.journal_bytes(),
            f"{instance.run_dir.name} retained journal payload": instance.retained()["payload_bytes"],
            f"{instance.run_dir.name} archive files": sum(p.stat().st_size for p in (instance.run_dir / "archive/root").rglob("*") if p.is_file()),
        })
    packet.obs["local_bytes"]["ClickHouse history in active parts"] = int(fixture.ch_scalar(
        "SELECT coalesce(sum(bytes_on_disk),0) FROM system.parts WHERE active AND database='boring_cdc' AND table='event_history_v1'"
    ))
    packet.obs["local_bytes"]["PostgreSQL orders relation"] = int(fixture.pg("SELECT pg_total_relation_size('orders')"))


def initialize(fixture, name, mode, slot, args):
    fixture.initialize_pipeline(name, mode, slot, window_ms=args.window_ms, schedule_ms=args.schedule_ms,
                                segment_bytes=args.segment_bytes)


def run(fixture, peer, packet, args):
    fixture.disk_preflight()
    fixture.provision()
    if peer is not None:
        peer.pg_port, peer.endpoint, peer.ssl = fixture.pg_port, fixture.endpoint, fixture.ssl
    fixture.seed(args.rows)
    scenario = args.scenario
    mode = "clickhouse" if scenario in ("S3", "control") else "fanout"
    initialize(fixture, "shared" if mode == "fanout" else "serving", mode, "boring_slot", args)
    anchor = bootstrap(fixture, packet, "Primary", args)
    scope, _ = scope_and_seed_selector(fixture, anchor, packet)
    archive = fixture
    peer_anchor = None
    if scenario == "control":
        initialize(peer, "archive", "archive", "boring_slot_archive", args)
        peer_anchor = bootstrap(peer, packet, "Archive control", args)
        archive = peer
    wanted_slots = 2 if scenario == "control" else 1
    packet.obs["source"]["Baseline"] = fixture.measure_source()
    packet.gate("baseline slot count", packet.obs["source"]["Baseline"]["slot_count"] == wanted_slots)
    verify(fixture, packet, scope, archive if scenario != "S3" else None, "Baseline")
    packet.obs["stage"] = "workload"
    xid, boundary, committed = workload(fixture, anchor, packet, args)
    targets = [(fixture, "clickhouse", boundary["last_seq"])]
    if mode == "fanout":
        targets.append((fixture, "archive", boundary["last_seq"]))
    if peer_anchor is not None:
        other = wait_until(lambda: peer.captured(xid, peer_anchor), args.timeout, "control archive capture", peer.alive)
        targets.append((peer, "archive", other["last_seq"]))
    await_deliveries(targets, packet, args, committed, "Mutation delivery after terminal commit")
    packet.obs["source"]["Terminal workload"] = fixture.measure_source()
    packet.obs["workload_decoding"] = {
        field: packet.obs["source"]["Terminal workload"][field] - packet.obs["source"]["Baseline"][field]
        for field in ("decoded_transactions", "decoded_bytes")
    }
    packet.gate("terminal slot count", packet.obs["source"]["Terminal workload"]["slot_count"] == wanted_slots)
    if scenario == "S2":
        outage(fixture, anchor, packet, args, "clickhouse")
        verify(fixture, packet, scope, archive, "After ClickHouse recovery")
        outage(fixture, anchor, packet, args, "archive")
    elif scenario == "S3":
        late_attach(fixture, anchor, packet, args, boundary)
    elif scenario == "S4":
        expired_replay(fixture, anchor, packet, args)
        started = time.monotonic()
        initialize(peer, "recovery", "archive", "boring_slot_recovery", args)
        bootstrap(peer, packet, "Fresh recovery", args)
        packet.obs["timings"]["Recovery through new archive baseline"] = seconds(time.monotonic()-started)
        archive = peer
    verify(fixture, packet, scope, archive, "Final")
    collect_storage(fixture, peer if peer and peer.connector else None, packet)
    packet.obs["source"]["Final"] = fixture.measure_source()
    packet.obs["stage"] = "complete"


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=validator.SCENARIOS)
    parser.add_argument("--packet", type=Path, required=True)
    parser.add_argument("--gate", action="store_true", help="one real snapshot row followed by one delivered update")
    parser.add_argument("--scale-reason", default="")
    parser.add_argument("--probe", type=Path, help="validated probe packet used for sizing")
    args = parser.parse_args()
    args.rows = 1 if args.gate else int(os.getenv("BCDC_ARTICLE5_ROWS", "128"))
    args.batch = int(os.getenv("BCDC_ARTICLE5_BATCH", "64"))
    args.outage_s = int(os.getenv("BCDC_ARTICLE5_OUTAGE_S", "15"))
    args.window_ms = int(os.getenv("BCDC_ARTICLE5_REPLAY_WINDOW_MS", "15000" if args.scenario == "S4" else "86400000"))
    args.schedule_ms = int(os.getenv("BCDC_ARTICLE5_ARCHIVE_SCHEDULE_MS", "750"))
    args.segment_bytes = int(os.getenv("BCDC_ARTICLE5_ARCHIVE_SEGMENT_BYTES", "1048576"))
    args.timeout = int(os.getenv("BCDC_ARTICLE5_DEADLINE_S", "150"))
    if args.rows < 1 or args.batch < 1 or args.outage_s < 10 or args.outage_s % 5 or min(
        args.window_ms, args.schedule_ms, args.segment_bytes, args.timeout
    ) < 1 or (args.gate and args.scenario != "S1"):
        parser.error("invalid workload or timing knobs")
    return args


def interrupt(signum, _frame):
    raise KeyboardInterrupt(f"signal {signum}")


def main():
    args = arguments()
    os.umask(0o077)
    signal.signal(signal.SIGTERM, interrupt)
    packet = Packet(args.packet, args.scenario, args.rows, args)
    packet.obs["hardware"] = hardware("/var/tmp")
    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="article5-", dir="/var/tmp") as tmp:
        fixture = FanoutFixture(Path(tmp), packet, {"subprocess_s": args.timeout, "http_s": args.timeout})
        peer = fixture.peer() if args.scenario in ("S4", "control") else None
        exit_code = 0
        try:
            packet.manifest["git_commit"] = fixture.command(["git", "rev-parse", "HEAD"])
            packet.manifest["binary_sha256"] = sha(fixture.binary)
            if args.probe:
                probe = validator.validate(args.probe)
                check(probe["result"] == "pass", "sizing probe did not pass")
                seed = probe["storage"]["postgres_seed"]["rows"]
                timing = probe["timings"]
                active = sum(value for label, value in timing.items() if label.startswith("Primary"))
                packet.obs["sizing_probe"] = {
                    "seed_rows": seed, "bootstrap_s": timing["Primary bootstrap"],
                    "baseline_delivery_s": max(value for label, value in timing.items() if "baseline delivery" in label),
                    "full_fixture_s": timing["Fixture wall time"], "linear_baseline_estimate_s": seconds(active * args.rows / seed),
                    "archive_bytes": probe["local_bytes"]["shared archive files"],
                }
                packet.manifest["sizing_probe_manifest_sha256"] = sha(args.probe / "manifest.json")
            fixture.monitor_docker_starts()
            run(fixture, peer, packet, args)
        except (Exception, KeyboardInterrupt) as error:
            exit_code = 1
            detail = fixture.redact(str(error))
            packet.obs["failure"] = {"type": type(error).__name__, "detail": detail}
            print(f"{packet.obs['stage']}: {detail}", flush=True)
        finally:
            isolated = fixture.finish_docker_monitor()
            packet.obs["gates"]["timed Docker isolation"] = isolated
            if not isolated:
                exit_code = 1
            logs = {}
            failures = []
            for instance in (peer, fixture):
                if instance is not None:
                    failures.extend(instance.close())
                    if instance.log.exists():
                        stdout = instance.log.read_text(errors="replace")
                        logs[instance.run_dir.name] = {
                            "codes": sorted(set(CODES.findall(stdout))),
                            "archive_delivery_failures": stdout.count("M5_ARCHIVE_DELIVERY_FAILED"),
                        }
            if failures:
                packet.obs["cleanup_failures"] = failures
                exit_code = 1
            packet.obs["connector_logs"] = logs
            packet.obs["timings"]["Fixture wall time"] = seconds(time.monotonic()-started)
            packet.obs.update(exit_code=exit_code, result="pass" if exit_code == 0 else "fail")
            packet.seal(fixture.sensitive)
    print(f"Article 5 {args.scenario} {packet.obs['result']}: {args.packet}", flush=True)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
