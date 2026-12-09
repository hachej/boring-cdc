"""Disposable PostgreSQL, ClickHouse and CLI fixture for the article."""

import contextlib
import json
import os
import platform
import re
import secrets
import socket
import sqlite3
import ssl
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from article4_packet import REPO


HISTORY = "boring_cdc.event_history_v1"
PG_IMAGE = "docker.io/library/postgres:17.6@sha256:00bc86618629af00d2937fdc5a5d63db3ff8450acf52f0636ec813c7f4902929"
CH_IMAGE = "docker.io/clickhouse/clickhouse-server:25.8.2.29@sha256:74c213b4d4cb4854c2497694df0c2d153c041003eadbb0457ae62c28cb8d723f"
CONFIG = "tests/fixtures/m1_config/representative.toml"
DDL = "contracts/clickhouse/ddl.sql"
CANONICAL = "contracts/clickhouse/canonical-query.sql"
PREREQUISITES = "scripts/setup/durable_simple_prerequisites.sql"
BACKFILL_BUDGET = 4 * 1024**3
STATE_BUDGET = 12 * 1024**3
SPOOL_BUDGET = 5 * 1024**3
DOCKER_BUDGET = 10 * 1024**3
ITEMS_BYTES = 3072
CHUNK_ROWS = 256
CODES = re.compile(r"\b(?:M[0-9]|BCDC|E)_[A-Z0-9]+(?:_[A-Z0-9]+)+\b")


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def seconds(elapsed):
    return round(elapsed, 6)


def ports():
    with socket.socket() as status, socket.socket() as metrics:
        for port in (status, metrics):
            port.bind(("127.0.0.1", 0))
        return status.getsockname()[1], metrics.getsockname()[1]


def wait_until(read, timeout, what, alive=lambda: None):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        alive()
        result = read()
        if result is not None:
            return result
        time.sleep(0.025)
    raise RuntimeError(f"timed out waiting for {what}")


class Fixture:
    def __init__(self, work, packet, deadlines):
        self.work = work
        self.packet = packet
        self.deadlines = deadlines
        self.run_dir = work / "run"
        self.journal = self.run_dir / "state/boring.db"
        self.log = work / "connector.log"
        self.connector = None
        suffix = secrets.token_hex(6)
        self.pg_name = f"article4-{suffix}-pg"
        self.ch_name = f"article4-{suffix}-ch"
        self.containers = []
        self.credentials = {name: secrets.token_hex(24) for name in
                            ("postgres", "admin", "runtime", "control", "application", "ch_admin", "ch_runtime")}
        self.sensitive = list(self.credentials.values())
        self.env = {k: v for k, v in os.environ.items()
                    if k not in {"PG_ADMIN", "PG_RUNTIME", "PG_CONTROL", "CH_MAINT", "CH_RUNTIME",
                                 "BORING_CDC_POSTGRES_PASSWORD_FILE", "PGPASSWORD"}}
        self.binary = (Path(os.getenv("CARGO_TARGET_DIR", "target")) / "release/boring-cdc").resolve()
        self.ssl = None
        self.endpoint = None
        self.pg_port = None
        self.docker_monitor = None

    def redact(self, content):
        for secret in sorted(self.sensitive, key=len, reverse=True):
            content = content.replace(secret, "<redacted>")
        return content

    def command(self, args, data=None, *, env=None, cwd=REPO, timeout=None):
        result = subprocess.run(args, input=data, text=True, capture_output=True,
                                env=env or self.env, cwd=cwd, timeout=timeout or self.deadlines["subprocess_s"])
        if result.returncode:
            diagnostic = self.redact(result.stderr.strip() or result.stdout.strip())
            raise RuntimeError(f"{Path(args[0]).name} exited {result.returncode}: {diagnostic[-1800:]}")
        return result.stdout.strip()

    def docker(self, *args, data=None):
        return self.command(["docker", *args], data)

    def pg(self, sql, *, app=False, args=()):
        user = "boring_cdc_app" if app else "boring_cdc"
        role = "application" if app else "postgres"
        return self.command(
            ["psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1",
             "-p", self.pg_port, "-U", user, "-d", "boring_cdc", *args],
            sql, env={**self.env, "PGPASSWORD": self.credentials[role]},
        )

    @contextlib.contextmanager
    def ch_response(self, sql, *, runtime=False, params=None, fmt="JSONEachRow",
                    query_id=None, data=None, stream=False):
        user, role = ("boring_cdc_runtime", "ch_runtime") if runtime else ("fixture_admin", "ch_admin")
        settings = {"default_format": fmt, "wait_end_of_query": "0" if stream else "1",
                    "output_format_json_quote_64bit_integers": "0", **(params or {})}
        headers = {"X-ClickHouse-User": user, "X-ClickHouse-Key": self.credentials[role]}
        if query_id is not None:
            settings.update(query_id=query_id, log_comment=query_id)
        if data is not None:
            settings["query"] = sql
            headers["Content-Length"] = str(os.fstat(data.fileno()).st_size)
        request = urllib.request.Request(
            f"{self.endpoint}/?{urllib.parse.urlencode(settings)}",
            data=sql.encode() if data is None else data, headers=headers,
        )
        try:
            with urllib.request.urlopen(request, context=self.ssl,
                                        timeout=self.deadlines["http_s"]) as response:
                yield response
        except urllib.error.HTTPError as error:
            message = self.redact(error.read(4096).decode(errors="replace"))
            raise RuntimeError(f"ClickHouse HTTP {error.code}: {message[-1800:]}") from None

    def ch(self, sql, **kwargs):
        with self.ch_response(sql, **kwargs) as response:
            return response.read().decode()

    def iter_rows(self, sql, **kwargs):
        with self.ch_response(sql, stream=True, **kwargs) as response:
            yield from map(json.loads, response)

    def rows(self, sql, **kwargs):
        return list(self.iter_rows(sql, **kwargs))

    def ch_scalar(self, sql):
        return self.ch(sql, fmt="TabSeparated").strip()

    def ch_admin_ddl(self, sql):
        return self.docker("exec", "-i", self.ch_name, "clickhouse-client", "--user", "fixture_admin",
                           "--password", self.credentials["ch_admin"], "--multiquery", data=sql)

    def disk_preflight(self):
        docker_root = Path(self.docker("info", "--format", "{{.DockerRootDir}}"))
        requirements = {"journal": (self.work, STATE_BUDGET + SPOOL_BUDGET),
                        "docker": (docker_root, DOCKER_BUDGET)}
        volumes = {}
        for role, (path, budget) in requirements.items():
            fs = os.statvfs(path)
            volumes[role] = {"device": fs.f_fsid, "free_bytes": fs.f_bavail * fs.f_frsize,
                             "required_bytes": budget}
        shared = volumes["docker"]["device"] == volumes["journal"]["device"]
        self.packet.obs["disk_preflight"] = {"shared_volume": shared, "volumes": volumes}
        if shared:
            check(volumes["docker"]["free_bytes"] >= sum(v["required_bytes"] for v in volumes.values()),
                  "insufficient shared Docker and journal disk space")
        else:
            check(all(v["free_bytes"] >= v["required_bytes"] for v in volumes.values()),
                  "insufficient Docker or journal disk space")

    def monitor_docker_starts(self):
        baseline = self.docker("ps", "--format", "{{.ID}}").splitlines()
        self.packet.obs["docker_isolation"] = {"preexisting_running_containers": len(baseline)}
        with (self.work / "docker-starts").open("w") as log:
            self.docker_monitor = subprocess.Popen(
                ["docker", "events", "--since", str(time.time()), "--filter", "type=container",
                 "--filter", "event=start", "--format", "{{.Actor.Attributes.name}}"],
                stdout=log, stderr=subprocess.DEVNULL, env=self.env,
            )

    def finish_docker_monitor(self):
        if self.docker_monitor is None:
            return True
        running = self.docker_monitor.poll() is None
        if running:
            self.docker_monitor.terminate()
            self.docker_monitor.wait(timeout=10)
        starts = (self.work / "docker-starts").read_text().splitlines()
        external = sum(name not in self.containers for name in starts)
        self.packet.obs["docker_isolation"].update(
            monitor_running_at_end=running,
            fixture_container_starts=len(starts) - external,
            external_container_starts=external,
        )
        return running and external == 0

    def provision(self):
        pg_password = self.work / "pg-password"
        pg_password.write_text(self.credentials["postgres"] + "\n")
        self.containers.append(self.pg_name)
        self.docker("run", "-d", "--name", self.pg_name, "--platform", "linux/amd64",
                    "-p", "127.0.0.1::5432", "-e", "POSTGRES_DB=boring_cdc", "-e", "POSTGRES_USER=boring_cdc",
                    "-e", "POSTGRES_PASSWORD_FILE=/run/secrets/postgres_password",
                    "-v", f"{pg_password}:/run/secrets/postgres_password:ro", PG_IMAGE,
                    "postgres", "-c", "wal_level=logical", "-c", "max_slot_wal_keep_size=65536MB",
                    "-c", "tcp_keepalives_idle=30", "-c", "tcp_keepalives_interval=10",
                    "-c", "tcp_keepalives_count=3", "-c", "client_connection_check_interval=10s")
        self.pg_port = self.docker("port", self.pg_name, "5432/tcp").rsplit(":", 1)[1]
        tls = self.work / "tls"
        tls.mkdir()
        (tls / "extensions").write_text("subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n")
        self.command(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                      "-keyout", "ca.key", "-out", "ca.pem", "-subj", "/CN=article4-local-ca",
                      "-addext", "keyUsage=critical,keyCertSign,cRLSign"], cwd=tls)
        self.command(["openssl", "req", "-newkey", "rsa:2048", "-nodes", "-keyout", "server.key",
                      "-out", "server.csr", "-subj", "/CN=127.0.0.1"], cwd=tls)
        self.command(["openssl", "x509", "-req", "-in", "server.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
                      "-CAcreateserial", "-out", "server.crt", "-days", "1", "-extfile", "extensions"], cwd=tls)
        (tls / "server.key").chmod(0o644)
        (tls / "server.crt").chmod(0o644)
        xml = self.work / "clickhouse.xml"
        xml.write_text("""<clickhouse>
  <https_port>8443</https_port>
  <openSSL><server>
    <certificateFile>/etc/clickhouse-server/tls/server.crt</certificateFile>
    <privateKeyFile>/etc/clickhouse-server/tls/server.key</privateKeyFile>
    <verificationMode>none</verificationMode>
  </server></openSSL>
</clickhouse>
""")
        xml.chmod(0o644)
        ch_env = self.work / "clickhouse.env"
        ch_env.write_text(f"CLICKHOUSE_USER=fixture_admin\nCLICKHOUSE_PASSWORD={self.credentials['ch_admin']}\n"
                          "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1\n")
        self.containers.append(self.ch_name)
        self.docker("run", "-d", "--name", self.ch_name, "--platform", "linux/amd64",
                    "-p", "127.0.0.1::8443", "--env-file", str(ch_env),
                    "-v", f"{xml}:/etc/clickhouse-server/config.d/article4-https.xml:ro",
                    "-v", f"{tls / 'server.key'}:/etc/clickhouse-server/tls/server.key:ro",
                    "-v", f"{tls / 'server.crt'}:/etc/clickhouse-server/tls/server.crt:ro", CH_IMAGE)
        port = self.docker("port", self.ch_name, "8443/tcp").rsplit(":", 1)[1]
        self.endpoint = f"https://127.0.0.1:{port}"
        self.ssl = ssl.create_default_context(cafile=str(tls / "ca.pem"))
        for image, name in ((PG_IMAGE, self.pg_name), (CH_IMAGE, self.ch_name)):
            self.packet.manifest["images"][image.split("@")[0]] = {
                "pinned_reference": image, "local_image_id": self.docker("inspect", "-f", "{{.Image}}", name)
            }

        readiness_errors = {}

        def ready(name, read):
            try:
                return read()
            except (OSError, RuntimeError) as error:
                readiness_errors[name] = self.redact(str(error))
                time.sleep(0.2)
                return None

        try:
            pg_version = wait_until(lambda: ready("postgres", lambda: self.pg("SHOW server_version")),
                                    60, "PostgreSQL")
            ch_version = wait_until(lambda: ready("clickhouse", lambda: self.ch_scalar("SELECT version()")),
                                    60, "ClickHouse")
        except RuntimeError as error:
            name = self.ch_name if "clickhouse" in readiness_errors else self.pg_name
            logs = subprocess.run(["docker", "logs", "--tail", "20", name], capture_output=True, text=True)
            print(self.redact(logs.stdout + logs.stderr), flush=True)
            raise RuntimeError(f"{error}: {readiness_errors}") from None
        check(pg_version.startswith("17.6") and ch_version == "25.8.2.29", "unexpected server versions")
        self.packet.manifest["tools"] = {
            "postgresql": pg_version, "clickhouse": ch_version, "python": platform.python_version(),
            "psql": self.command(["psql", "--version"]), "rustc": self.command(["rustc", "--version"]),
            "cargo": self.command(["cargo", "--version"]),
            "docker": self.docker("version", "--format", "{{.Server.Version}}"),
        }
        self.ch_admin_ddl((REPO / DDL).read_text())
        self.ch_admin_ddl(
            f"CREATE USER boring_cdc_runtime IDENTIFIED WITH sha256_password BY '{self.credentials['ch_runtime']}';"
            f"GRANT SELECT ON boring_cdc.* TO boring_cdc_runtime;"
            f"GRANT INSERT ON {HISTORY} TO boring_cdc_runtime;"
            "GRANT INSERT ON boring_cdc.batch_markers_v1 TO boring_cdc_runtime;"
        )

    def seed(self, rows):
        psql_args = [arg for role in ("admin", "runtime", "control", "application")
                     for arg in ("-v", f"{role}_password={self.credentials[role]}")]
        self.pg((REPO / PREREQUISITES).read_text(), args=psql_args)
        self.pg(f"""
ALTER TABLE public.orders RENAME COLUMN total TO status;
ALTER TABLE public.orders ALTER COLUMN status TYPE text;
ALTER TABLE public.orders ALTER COLUMN status SET NOT NULL;
ALTER TABLE public.orders ADD COLUMN amount_cents bigint NOT NULL;
ALTER TABLE public.orders ADD COLUMN items text NOT NULL;
ALTER TABLE public.orders ALTER COLUMN items SET STORAGE EXTERNAL;
CREATE FUNCTION public.article4_items(seed text, order_id bigint) RETURNS text
LANGUAGE SQL IMMUTABLE STRICT AS $$
    SELECT string_agg(md5('workload-v4-orders:' || seed || ':' || order_id || ':' || n), '' ORDER BY n)
    FROM generate_series(1, {ITEMS_BYTES // 32}) AS n
$$;
INSERT INTO public.orders
SELECT id, 'created', id * 17 - 31, public.article4_items('seed', id)
FROM generate_series(1, {rows}) AS id;
""")
        size, observed_rows, width, toast_heap = map(int, self.pg("""
SELECT pg_total_relation_size('public.orders'), count(*), min(octet_length(items)),
       (SELECT pg_relation_size(reltoastrelid) FROM pg_class WHERE oid='public.orders'::regclass)
FROM public.orders
""").split("|"))
        check(observed_rows == rows and width == ITEMS_BYTES and toast_heap > 0,
              "source fixture row count or out-of-line TOAST differs from the workload")
        self.packet.obs["storage"]["postgres_seed"] = {
            "bytes": size, "rows": observed_rows, "items_width": width, "toast_heap_bytes": toast_heap,
        }
        check(size < BACKFILL_BUDGET, "fixture relation exceeds concurrent-backfill byte budget")

    def initialize(self):
        def pg_dsn(role, user):
            return "postgresql:" f"//{user}:{self.credentials[role]}@127.0.0.1:{self.pg_port}/boring_cdc?sslmode=disable"

        runtime = {
            "PG_RUNTIME": pg_dsn("runtime", "boring_cdc_runtime"),
            "PG_CONTROL": pg_dsn("control", "boring_cdc_control_writer"),
            "CH_RUNTIME": self.endpoint.replace("://", f"://boring_cdc_runtime:{self.credentials['ch_runtime']}@"),
        }
        init = {
            "PG_ADMIN": pg_dsn("admin", "boring_cdc_admin"),
            "CH_MAINT": self.endpoint.replace("://", f"://fixture_admin:{self.credentials['ch_admin']}@"),
        }
        self.sensitive.extend([*runtime.values(), *init.values()])
        for location in ("state/spool", "state/tmp", "archive/root"):
            (self.run_dir / location).mkdir(parents=True, exist_ok=True)
        status, metrics = ports()
        config = (REPO / CONFIG).read_text()
        replacements = {
            'total = "numeric:nullable"': 'status = "text:not-null", amount_cents = "int8:not-null", items = "text:not-null"',
            "chunk_rows = 1000": f"chunk_rows = {CHUNK_ROWS}",
            "concurrent_backfill_bytes = 200000000": f"concurrent_backfill_bytes = {BACKFILL_BUDGET}",
            "total_bytes = 1000000000": f"total_bytes = {STATE_BUDGET}",
            "127.0.0.1:8787": f"127.0.0.1:{status}",
            "127.0.0.1:8788": f"127.0.0.1:{metrics}",
            "https://clickhouse.local:8443": self.endpoint,
            "unsafe_local_experiment = false": "unsafe_local_experiment = true",
        }
        for before, after in replacements.items():
            check(config.count(before) == 1, "representative fixture config drifted")
            config = config.replace(before, after)
        config = config.replace("verify_tls = true", "verify_tls = false", 1)
        (self.run_dir / "boring-cdc.toml").write_text(config)
        dry_run = self.command([str(self.binary), "init", "--dry-run", "--json"], cwd=self.run_dir)
        token = json.loads(dry_run)["data"]["confirm_token"]
        self.sensitive.append(token)
        self.command([str(self.binary), "init", "--confirm", "--confirm-token", token, "--json"],
                     cwd=self.run_dir, env={**self.env, **init, "SSL_CERT_FILE": str(self.work / "tls/ca.pem")})
        self.runtime_env = {**self.env, **runtime, "SSL_CERT_FILE": str(self.work / "tls/ca.pem")}

    def start(self):
        with self.log.open("w") as log:
            self.connector = subprocess.Popen([str(self.binary), "run", "--bootstrap"], cwd=self.run_dir,
                                              env=self.runtime_env, stdout=log, stderr=subprocess.STDOUT)

    def alive(self):
        check(self.connector.poll() is None, f"connector exited with {self.connector.returncode}")

    def stop_connector(self):
        if self.connector and self.connector.poll() is None:
            self.connector.terminate()
            try:
                self.connector.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.connector.kill()
                self.connector.wait()

    def close(self):
        self.stop_connector()
        failures = []
        for container in reversed(self.containers):
            result = subprocess.run(["docker", "rm", "-fv", container], capture_output=True, text=True)
            if result.returncode and "No such container" not in result.stderr:
                failures.append(container.rsplit("-", 1)[1])
        return failures

    @contextlib.contextmanager
    def read_journal(self):
        db = sqlite3.connect(f"{self.journal.as_uri()}?mode=ro", uri=True, timeout=1)
        db.row_factory = sqlite3.Row
        try:
            db.execute("BEGIN")
            yield db
        finally:
            db.close()

    def anchor(self):
        with self.read_journal() as db:
            row = db.execute("""
SELECT a.*, d.destination_id, d.configuration_fingerprint
FROM bootstrap_anchors a JOIN destinations d USING (capture_epoch, generation)
WHERE a.state='complete' AND d.kind='clickhouse'
""").fetchone()
            return dict(row) if row else None

    def checkpoint(self, db, anchor):
        row = db.execute("""
SELECT journal_seq FROM destination_checkpoints
WHERE destination_id=:destination_id AND capture_epoch=:capture_epoch AND generation=:generation
  AND configuration_fingerprint=:configuration_fingerprint AND current_failure_id IS NULL
""", anchor).fetchone()
        return row[0] if row else None

    def baseline(self, anchor):
        with self.read_journal() as db:
            if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='m4_snapshot_batch_intents'").fetchone():
                return None
            rows = db.execute("""
SELECT first_snapshot_seq, last_snapshot_seq FROM m4_snapshot_batch_intents
WHERE destination_id=:destination_id AND capture_epoch=:capture_epoch AND generation=:generation
  AND anchor_id=:anchor_id AND configuration_fingerprint=:configuration_fingerprint AND state='verified'
ORDER BY first_snapshot_seq
""", anchor).fetchall()
            checkpoint = self.checkpoint(db, anchor)
        next_seq = anchor["start_seq"] + 1
        for first, last in rows:
            if first != next_seq:
                return None
            next_seq = last + 1
        if rows and next_seq - 1 == anchor["snapshot_complete_seq"] and checkpoint is not None \
                and checkpoint >= anchor["post_copy_fence_seq"]:
            return {"verified_snapshot_batches": len(rows), "checkpoint_seq": checkpoint,
                    "snapshot_complete_seq": anchor["snapshot_complete_seq"],
                    "post_copy_fence_seq": anchor["post_copy_fence_seq"]}
        return None

    def transact(self, sql):
        raw = self.pg(f"BEGIN;\n{sql}\nSELECT pg_current_xact_id()::text;\nCOMMIT;\n", app=True)
        return str(int(raw) % (1 << 32))

    def captured(self, xid, anchor):
        with self.read_journal() as db:
            row = db.execute("""
SELECT end_lsn, first_seq, last_seq, event_count FROM source_transactions
WHERE xid=? AND capture_epoch=? AND state='committed'
""", (xid, anchor["capture_epoch"])).fetchone()
            return dict(row) if row else None

    def delivered(self, boundary, anchor):
        with self.read_journal() as db:
            checkpoint = self.checkpoint(db, anchor)
            if checkpoint is not None and checkpoint >= boundary["last_seq"]:
                return checkpoint
            return None


def hardware(path):
    usage = os.statvfs(path)
    cpu = next(line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
               if line.startswith("model name"))
    memory = int(Path("/proc/meminfo").read_text().splitlines()[0].split()[1]) * 1024
    return {"architecture": platform.machine(), "kernel": platform.release(), "cpu_model": cpu,
            "logical_cpus": len(os.sched_getaffinity(0)), "memory_bytes": memory,
            "load_average": list(os.getloadavg()), "free_bytes": usage.f_bavail * usage.f_frsize}
