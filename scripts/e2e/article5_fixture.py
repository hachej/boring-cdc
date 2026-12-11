"""Pinned disposable fixture and measurements shared by the Article 5 scenarios."""

import copy
import json
import time

from article4_fixture import (
    BACKFILL_BUDGET, CONFIG, Fixture, PG_IMAGE, REPO, STATE_BUDGET, check, ports, seconds, wait_until,
)


SLOTS_SQL = """
SELECT coalesce(json_agg(s ORDER BY slot_name),'[]') FROM (
  SELECT slot_name, active, restart_lsn::text, confirmed_flush_lsn::text,
         pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)::bigint AS retained_wal_bytes,
         total_txns, total_bytes, spill_txns, spill_bytes, stream_txns, stream_bytes
    FROM pg_replication_slots LEFT JOIN pg_stat_replication_slots USING (slot_name)
   WHERE slot_type='logical'
) s
"""
SNAPSHOT_COUNTER_SQL = """
SELECT coalesce(json_agg(s ORDER BY queryid),'[]') FROM (
 SELECT queryid, calls, rows
 FROM pg_stat_statements
 WHERE userid='boring_cdc_runtime'::regrole AND query ILIKE '%public%orders%'
 AND query ILIKE '%SELECT%'
) s
"""
ORACLE_SQL = """
SELECT coalesce(json_agg(r ORDER BY r.id),'[]') FROM public.orders r
"""


class FanoutFixture(Fixture):
    def docker(self, *args, data=None):
        if args[0] == "run" and PG_IMAGE in args:
            args += ("-c", "shared_preload_libraries=pg_stat_statements", "-c", "track_io_timing=on")
        if args[0] == "run" and "127.0.0.1::8443" in args:
            # Docker reallocates an ephemeral mapping across stop/start.
            clickhouse_port, _ = ports()
            args = tuple(f"127.0.0.1:{clickhouse_port}:8443" if part == "127.0.0.1::8443" else part
                         for part in args)
        return super().docker(*args, data=data)

    def provision(self):
        super().provision()
        self.pg("CREATE EXTENSION pg_stat_statements")

    def initialize_pipeline(self, name, mode, slot, *, window_ms, schedule_ms, segment_bytes):
        self.run_dir = self.work / name
        self.journal = self.run_dir / "state/boring.db"
        self.log = self.work / f"{name}.log"
        self.slot = slot
        self.mode = mode
        for location in ("state/spool", "state/tmp", "archive/root"):
            (self.run_dir / location).mkdir(parents=True, mode=0o700, exist_ok=True)
        status, metrics = ports()
        config = (REPO / CONFIG).read_text()
        changes = {
            "schema_version = 1": f'schema_version = 1\ndelivery = "{mode}"',
            'slot = "boring_slot"': f'slot = "{slot}"',
            'total = "numeric:nullable"': 'status = "text:not-null", amount_cents = "int8:not-null", items = "text:not-null"',
            "chunk_rows = 1000": "chunk_rows = 256",
            "concurrent_backfill_bytes = 200000000": f"concurrent_backfill_bytes = {BACKFILL_BUDGET}",
            "total_bytes = 1000000000": f"total_bytes = {STATE_BUDGET}",
            "127.0.0.1:8787": f"127.0.0.1:{status}",
            "127.0.0.1:8788": f"127.0.0.1:{metrics}",
            "https://clickhouse.local:8443": self.endpoint,
            "unsafe_local_experiment = false": "unsafe_local_experiment = true",
            'formats = ["jsonl", "parquet"]': 'formats = ["jsonl"]',
            "schedule_ms = 60000": f"schedule_ms = {schedule_ms}",
            "segment_bytes = 67108864": f"segment_bytes = {segment_bytes}",
            "replay_window_ms = 86400000": f"replay_window_ms = {window_ms}",
        }
        for before, after in changes.items():
            check(config.count(before) == 1, f"fixture configuration drifted for {before.split()[0]}")
            config = config.replace(before, after)
        config = config.replace("verify_tls = true", "verify_tls = false", 1)
        (self.run_dir / "boring-cdc.toml").write_text(config)
        ca = str(self.work / "tls/ca.pem")

        def pg_dsn(role, user):
            return "postgresql:" f"//{user}:{self.credentials[role]}@127.0.0.1:{self.pg_port}/boring_cdc?sslmode=disable"

        runtime = {
            "PG_RUNTIME": pg_dsn("runtime", "boring_cdc_runtime"),
            "PG_CONTROL": pg_dsn("control", "boring_cdc_control_writer"),
        }
        if mode != "archive":
            runtime["CH_RUNTIME"] = self.endpoint.replace("://", f"://boring_cdc_runtime:{self.credentials['ch_runtime']}@")
        init = {"PG_ADMIN": pg_dsn("admin", "boring_cdc_admin")}
        self.sensitive.extend([*runtime.values(), *init.values()])
        self.runtime_env = {**self.env, **runtime, "SSL_CERT_FILE": ca}
        token = json.loads(self.cli("init", "--dry-run", "--json"))["data"]["confirm_token"]
        self.sensitive.append(token)
        self.command([str(self.binary), "init", "--confirm", "--confirm-token", token, "--json"],
                     cwd=self.run_dir, env={**self.env, **init, "SSL_CERT_FILE": ca})

    def peer(self):
        peer = copy.copy(self)
        peer.connector = None
        peer.containers = []
        return peer

    def cli(self, *argv):
        return self.command([str(self.binary), *argv], cwd=self.run_dir, env=self.runtime_env)

    def operator(self, *argv):
        plan = json.loads(self.cli(*argv, "--dry-run", "--json"))
        token = plan["confirmation"]["confirm_token"]
        self.sensitive.append(token)
        result = json.loads(self.cli(*argv, "--confirm", "--confirm-token", token, "--json"))
        check(result["outcome"] == "success", "archive operator mutation failed")
        return result["code"]

    def anchor(self):
        with self.read_journal() as db:
            row = db.execute("""
SELECT a.*, d.destination_id, d.configuration_fingerprint
FROM bootstrap_anchors a JOIN destinations d USING (capture_epoch, generation)
WHERE a.state='complete' AND d.destination_id=?
""", ("archive" if self.mode == "archive" else "clickhouse",)).fetchone()
            return dict(row) if row else None

    def checkpoint_for(self, destination):
        with self.read_journal() as db:
            row = db.execute("""
SELECT c.journal_seq
FROM destination_checkpoints c WHERE destination_id=?
  AND (?='clickhouse' OR EXISTS (
      SELECT 1 FROM archive_generations g WHERE g.destination_id=c.destination_id AND g.state='live'
        AND g.capture_epoch=c.capture_epoch AND g.generation=c.generation))
""", (destination, destination)).fetchone()
            return row[0] if row else None

    def wait_boundary(self, destination, sequence, timeout):
        def done():
            point = self.checkpoint_for(destination)
            return point if point is not None and point >= sequence else None
        return wait_until(done, timeout, f"{destination} terminal checkpoint", self.alive)

    def measure_source(self):
        slots = json.loads(self.pg(SLOTS_SQL))
        return {
            "slots": slots,
            "slot_count": len(slots),
            "max_retained_wal_bytes": max((row["retained_wal_bytes"] or 0 for row in slots), default=0),
            "decoded_transactions": sum(row["total_txns"] or 0 for row in slots),
            "decoded_bytes": sum(row["total_bytes"] or 0 for row in slots),
        }

    def sample(self, started):
        point = {}
        with self.read_journal() as db:
            head, = db.execute("SELECT coalesce(durable_journal_seq,0) FROM source_state").fetchone()
            point.update(dict(db.execute("SELECT destination_id,journal_seq FROM destination_checkpoints")))
            failures = [dict(row) for row in db.execute("""
                SELECT d.destination_id,f.failure_class,f.attempt,f.armed
                FROM destinations d JOIN processing_failures f ON f.failure_id=d.current_failure_id
            """)]
        source = self.measure_source()
        slot, = [row for row in source["slots"] if row["slot_name"] == self.slot]
        return {
            "elapsed_s": seconds(time.monotonic() - started), "head": head,
            **{name: point.get(name) for name in ("clickhouse", "archive")},
            **{f"{name}_lag": head - point.get(name, 0) for name in ("clickhouse", "archive")},
            "restart_lsn": slot["restart_lsn"], "retained_wal_bytes": slot["retained_wal_bytes"],
            "journal_bytes": self.journal_bytes(),
            "destination_failures": failures,
        }

    def journal_bytes(self):
        return sum(path.stat().st_size for path in self.journal.parent.glob(f"{self.journal.name}*"))

    def retained(self):
        with self.read_journal() as db:
            floor, rows, payload_bytes = db.execute(
                "SELECT min(journal_seq),count(*),coalesce(sum(length(payload)),0) FROM journal_events"
            ).fetchone()
            removed, = db.execute("SELECT count(*) FROM source_transactions WHERE state='gc_removed'").fetchone()
        return dict(first_seq=floor, rows=rows, payload_bytes=payload_bytes, removed_transactions=removed)

    def snapshot_proof(self):
        with self.read_journal() as db:
            tables = ("bootstrap_intents", "bootstrap_imports", "bootstrap_anchors", "m3_snapshot_events")
            counts = {name: db.execute(f"SELECT count(*) FROM {name}").fetchone()[0] for name in tables}
            epoch, slot = db.execute("SELECT capture_epoch,slot_name FROM source_state").fetchone()
        return {"counts": counts, "source_query_stats": json.loads(self.pg(SNAPSHOT_COUNTER_SQL)),
                "capture_epoch": epoch, "capture_slot": slot,
                "slots": [row["slot_name"] for row in self.measure_source()["slots"]]}
