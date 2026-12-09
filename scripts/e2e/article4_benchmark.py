"""Measure the same typed SQL and verify every timed result outside its timer."""

import collections
import concurrent.futures
import hashlib
import json
import random
import re
import shutil
import statistics
import sys
import tempfile
import threading
import time
import urllib.error

from article4_fixture import HISTORY, REPO, check, seconds
from article4_packet import validator
from article4_queries import (
    CANONICAL_SQL, FULL, NAIVE, digest, matches, oracle_analyst, s3_rows, scan_state, scope_parameters,
)


STYLES = {"S0": HISTORY, "S1": FULL, "S2": FULL, "S2n": NAIVE, "S3": HISTORY}
TABLE_FILTER = ("(database, table) IN (('boring_cdc','event_history_v1'),"
                "('bench','orders_full'),('bench','orders_naive'))")
WARM_RUNS = validator.STABLE_WARM_RUNS
HARNESS_VERSION = 3
RANDOM_SEED = 41302
QUERY_SETTINGS = {
    "max_threads": 4,
    "max_memory_usage": 16 * 1024**3,
    "max_bytes_before_external_sort": 256 * 1024**2,
    "max_bytes_before_external_group_by": 256 * 1024**2,
    "log_queries": 1,
    "log_queries_min_query_duration_ms": 0,
}
SAMPLE_MERGES = f"""
SELECT concat(database,'.',table) AS target, result_part_name,
       toUnixTimestamp64Micro(now64(6)) AS observed_us, num_parts
FROM system.merges WHERE {TABLE_FILTER}
"""
QUERY_LOG = """
SELECT log_comment, toString(type) AS event_type, exception_code, substring(exception, 1, 2000) AS exception_detail,
       memory_usage, read_rows, read_bytes, result_rows, query_duration_ms,
       toUnixTimestamp64Micro(query_start_time_microseconds) AS started_us,
       toUnixTimestamp64Micro(event_time_microseconds) AS finished_us
FROM system.query_log
WHERE type IN ('QueryFinish','ExceptionBeforeStart','ExceptionWhileProcessing')
  AND startsWith(log_comment,'article4-')
  AND initial_user='fixture_admin'
"""
ANALYST_SQL = {
    "A1": "SELECT status, count() AS orders FROM ({source}) GROUP BY status ORDER BY status",
    "A2": "SELECT status, sum(amount_cents) AS cents FROM ({source}) GROUP BY status ORDER BY status",
    "A3": "SELECT id, status, amount_cents, lower(hex(MD5(items))) AS items_md5 FROM ({source}) WHERE id=1",
    "A4": "SELECT countIf(isNull(items) OR empty(items)) AS null_or_empty FROM ({source})",
}


def install_view(fixture, scope, packet, provider):
    if provider == "generated":
        binary = fixture.binary.parent / "examples/article4_views"
        template = "<release-target>/examples/article4_views <run>/boring-cdc.toml <run>/state/boring.db"
        ddl = fixture.command(
            [str(binary), str(fixture.run_dir / "boring-cdc.toml"), str(fixture.journal)],
            timeout=fixture.deadlines["build_s"],
        )
        packet.obs["s3_view"] = {
            "generator_command_template": template,
            "generator_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
            "ddl_sha256": hashlib.sha256(ddl.encode()).hexdigest(),
        }
        packet.manifest["command_templates"].append(template)
    else:
        canonical = CANONICAL_SQL.strip().removesuffix(";").replace(
            "{capture_epoch:UInt64}", str(scope["capture_epoch"])
        ).replace("{logical_table_id:FixedString(64)}", f"'{scope['logical_table_id']}'")
        columns = []
        for i, name in enumerate(("id", "status", "amount_cents", "items")):
            cell = f"explicit_cells[{i + 1}]"
            value = f"base64URLDecode(tupleElement({cell}, 5))"
            expression = f"reinterpretAsInt64(reverse({value}))" if i in (0, 2) else value
            columns.append(f"{expression} AS {name}")
        ddl = f"CREATE VIEW bench.orders_current AS SELECT {', '.join(columns)} FROM ({canonical})"
    packet.sql[f"S3 view DDL ({provider})"] = ddl
    fixture.ch_admin_ddl(ddl)
    packet.obs["settings"]["s3_sql_provider"] = provider


def verify_view(fixture, packet, scope, oracle, deleted, canonical_state, provider):
    install_view(fixture, scope, packet, provider)
    packet.obs["settings"]["query_settings"] = QUERY_SETTINGS
    packet.obs["settings"]["timed_account"] = "fixture_admin"
    source = control_source("S3")
    packet.sql["Generated view gate state"] = source
    result, _, _, _ = scan_state(fixture.iter_rows(source, params=QUERY_SETTINGS), oracle, deleted)
    packet.obs["view_correctness"] = result
    good = matches(result) and result["state_sha256"] == canonical_state["state_sha256"]
    packet.obs["gates"]["generated_view_equals_canonical_and_postgres"] = good
    check(good, "generated view differs from canonical state or PostgreSQL")
    expected = oracle_analyst(oracle, set())
    observed = {}
    for name, template in ANALYST_SQL.items():
        sql = template.format(source=source)
        packet.sql[f"Generated view gate {name}"] = sql
        observed[name] = fixture.rows(sql, params=QUERY_SETTINGS)
    packet.obs["view_analyst_results"] = observed
    packet.obs["gates"]["generated_analyst_results_equal_postgres"] = observed == expected
    check(observed == expected, "generated view analyst query differs from PostgreSQL")


def control_source(style):
    table = "bench.orders_current" if style == "S3" else STYLES[style]
    final = " FINAL" if style in {"S2", "S2n"} else ""
    where = "" if style == "S3" else " WHERE is_deleted=0"
    return (f"SELECT CAST(id AS Int64) AS id, CAST(status AS String) AS status, "
            f"CAST(amount_cents AS Int64) AS amount_cents, CAST(items AS Nullable(String)) AS items "
            f"FROM {table}{final}{where}")


def storage(fixture, packet, moment, oracle_count):
    sql = f"""
SELECT concat(database,'.',table) AS target, count() AS parts, sum(rows) AS rows, sum(bytes_on_disk) AS bytes,
       sum(data_compressed_bytes) AS compressed_bytes, sum(data_uncompressed_bytes) AS uncompressed_bytes
FROM system.parts WHERE active AND {TABLE_FILTER}
GROUP BY target ORDER BY target
"""
    packet.sql["Active ClickHouse parts (storage)"] = sql
    pg_sql = "SELECT pg_total_relation_size('public.orders')"
    packet.sql["PostgreSQL relation size (storage)"] = pg_sql
    disk = {row["target"]: {k: v for k, v in row.items() if k != "target"} for row in fixture.rows(sql)}
    check(set(disk) == set(STYLES.values()), "storage proof lacks a table")
    disk["postgresql"] = {"bytes": int(fixture.pg(pg_sql)), "rows": oracle_count}
    disk["connector_allocated_bytes"] = sum(
        path.stat().st_blocks * 512 for path in fixture.run_dir.rglob("*") if path.is_file()
    )
    disk["history_rows_per_live_row"] = round(disk[HISTORY]["rows"] / oracle_count, 6)
    packet.obs["storage"][moment] = disk


def query_tasks(packet):
    tasks = {"S0": {"scan": CANONICAL_SQL}}
    for style in STYLES.keys() - {"S0"}:
        source = control_source(style)
        tasks[style] = {"scan": source, **{name: sql.format(source=source) for name, sql in ANALYST_SQL.items()}}
        packet.sql.update({f"{style} {name}": sql for name, sql in tasks[style].items()})
    return {(style, name): sql for style in STYLES for name, sql in tasks[style].items()}


class StreamQueryError(RuntimeError):
    pass


def response_rows(body):
    for line in body:
        try:
            yield json.loads(line)
        except (json.JSONDecodeError, UnicodeDecodeError) as error:
            raise StreamQueryError(line[:1024].decode(errors="replace").strip()) from error


def query_failure(fixture, error):
    detail = fixture.redact(str(error))
    resource = client_timeout(error) or bool(re.search(
        r"MEMORY_LIMIT_EXCEEDED|TIMEOUT_EXCEEDED|Code: (?:159|241)\b", detail
    ))
    return {"type": type(error).__name__, "detail": detail, "resource_limit": resource}


def client_timeout(error):
    return isinstance(error, TimeoutError) or (
        isinstance(error, urllib.error.URLError) and isinstance(error.reason, TimeoutError)
    )


def record_query_failure(fixture, record, started, error):
    record.setdefault("elapsed_s", seconds(time.monotonic() - started))
    failure = record["failure"] = query_failure(fixture, error)
    if not failure["resource_limit"]:
        return False
    query_id = record["query_id"]
    print(f"{query_id} reached a resource limit. Continuing with the next query.", flush=True)
    if client_timeout(error):
        fixture.ch(f"KILL QUERY WHERE query_id='{query_id}' SYNC")
    return True


def collect_profiles(fixture, packet, records):
    packet.sql["Benchmark query profiles"] = QUERY_LOG
    fixture.ch("SYSTEM FLUSH LOGS")
    profiles = {row["log_comment"]: row for row in fixture.rows(QUERY_LOG)}
    for query_id, record in records.items():
        profile = profiles.get(query_id)
        if profile is not None:
            profile["exception_detail"] = fixture.redact(profile["exception_detail"])
            if "failure" in record and profile["exception_code"] in {159, 241}:
                record["failure"]["resource_limit"] = True
        record["query_log"] = profile
        if record["verified"] is True:
            check(profile is not None and profile["event_type"] == "QueryFinish",
                  f"missing successful query profile for {query_id}")
            check(profile["result_rows"] == record["row_count"], "query log row count differs from consumed result")


def attempt(fixture, scope, task, sql, record, moment, oracle, deleted, predicted, visible, expected):
    style, name = task
    params = {**QUERY_SETTINGS, **(scope_parameters(scope) if style == "S0" else {})}
    with tempfile.TemporaryFile(dir=fixture.work) as body:
        started = time.monotonic()
        with fixture.ch_response(sql, params=params, query_id=record["query_id"], stream=True) as response:
            shutil.copyfileobj(response, body, length=256 * 1024)
        record["elapsed_s"] = seconds(time.monotonic() - started)
        body.seek(0)
        rows = response_rows(body)
        if name == "scan":
            if style == "S0":
                rows = s3_rows(rows)
            result, wrong, _, _ = scan_state(rows, oracle, deleted, visible=visible if style == "S1" else None)
            record["row_count"] = result["rows"]
            record["correctness"] = result
            record["output_sha256"] = result["state_sha256"]
            if style == "S1":
                check(result["missing_keys"] == 0 and result["rows"] > 0,
                      "plain scan omitted current live keys")
            elif style == "S2n":
                record["predicted_items_keys_match"] = wrong == predicted and result["null_items"] == len(predicted)
                check(matches(result, items=False) and record["predicted_items_keys_match"],
                      f"{moment} S2n scan differs from the predicted naive state")
            else:
                check(matches(result), f"{moment} {style} scan differs from PostgreSQL")
        else:
            result = list(rows)
            record.update(row_count=len(result), output_sha256=digest(result), analyst_result=result)
            if expected is not None:
                check(result == expected, f"{moment} {style} {name} differs from its reference")
    record["verified"] = style != "S1" or moment == "M2"


def classify(packet, moment, calls, failed_warmups):
    timings = packet.obs["timings"].setdefault("queries", {}).setdefault(moment, {})
    out = packet.obs.setdefault("moments", {}).setdefault(moment, {"styles": {}})
    for style in STYLES:
        style_out = out["styles"][style] = {"state": "unobserved"}
        timings[style] = {}
        warmup_qualified = (moment, style) not in failed_warmups
        for (tested_style, name), samples in calls.items():
            if tested_style != style or not samples:
                continue
            first, *warm = samples
            values = [sample["elapsed_s"] for sample in warm if sample["verified"] is True]
            timings[style][name] = {
                "first_observed_s": first["elapsed_s"] if first["verified"] is True else None,
                "warm_samples_s": values,
                "warm_median_s": statistics.median(values) if warmup_qualified and len(values) == WARM_RUNS else None,
                "query_ids": [sample["query_id"] for sample in samples],
            }
            if not warmup_qualified:
                timings[style][name]["warmup_qualified"] = False
            successful = next((sample for sample in samples if sample["verified"] is True), None)
            if successful is None:
                if name == "scan":
                    style_out["state"] = "resource limit"
                continue
            if name == "scan":
                style_out["state"] = "latency only" if style == "S0" else "observed"
                if style != "S0":
                    style_out["correctness"] = successful["correctness"]
            else:
                style_out.setdefault("analyst_results", {})[name] = successful["analyst_result"]


def measure(fixture, packet, scope, tasks, oracle, deleted, predicted, visible):
    outputs = {"M1": collections.defaultdict(list), "M2": collections.defaultdict(list),
               "M3": collections.defaultdict(list)}
    records = packet.obs["timed_query_results"] = {}
    warmup_failures = packet.obs["warmup_failures"] = {}
    observations = []
    oracle_results = {"S2": oracle_analyst(oracle, set()), "S3": oracle_analyst(oracle, set()),
                      "S2n": oracle_analyst(oracle, predicted)}
    packet.obs["oracle_analyst_results"] = oracle_results["S3"]
    rng = random.Random(RANDOM_SEED)

    def run(moment, task, repeat, reference=None):
        style, name = task
        query_id = f"article4-timed-{moment}-{style}-{name}-{repeat}"
        record = {"query_id": query_id, "verified": False}
        records[query_id] = record
        outputs[moment][task].append(record)
        started = time.monotonic()
        try:
            attempt(fixture, scope, task, tasks[task], record, moment, oracle, deleted, predicted, visible, reference)
        except Exception as error:
            if not record_query_failure(fixture, record, started, error):
                raise

    def stable(moment):
        for style in rng.sample(("S2", "S2n", "S3"), 3):
            query_id = f"article4-warmup-{moment}-{style}-scan"
            started = time.monotonic()
            try:
                with fixture.ch_response(tasks[(style, "scan")], params=QUERY_SETTINGS,
                                         query_id=query_id, stream=True) as response:
                    for _ in response_rows(response):
                        pass
            except Exception as error:
                record = warmup_failures[query_id] = {"query_id": query_id, "verified": False,
                                                       "moment": moment, "style": style}
                if not record_query_failure(fixture, record, started, error):
                    raise
        for repeat in range(WARM_RUNS + 1):
            order = list(tasks)
            rng.shuffle(order)
            for task in order:
                style, name = task
                run(moment, task, repeat, oracle_results.get(style, {}).get(name))
            print(f"{moment} completed timing round {repeat + 1} of {WARM_RUNS + 1}.", flush=True)
        state, _, reference, _ = scan_state(
            fixture.iter_rows(control_source("S1"), params=QUERY_SETTINGS), oracle, deleted, visible=visible,
        )

        def point_order(row):
            return row["status"], row["amount_cents"], row["items_md5"] or ""

        reference["A3"].sort(key=point_order)
        for (style, name), samples in outputs[moment].items():
            if style != "S1":
                continue
            for sample in samples:
                if "failure" in sample:
                    continue
                if name == "scan":
                    check(sample["output_sha256"] == state["state_sha256"],
                          "plain scan changed outside the merge window")
                else:
                    result = sample["analyst_result"]
                    if name == "A3":
                        result = sorted(result, key=point_order)
                    check(result == reference[name], f"{moment} S1 {name} differs from its reference")
                sample["verified"] = True

    def during_merge(table, pool):
        stop = threading.Event()
        active = threading.Event()

        def watch():
            while not stop.is_set():
                sample = [row for row in fixture.rows(SAMPLE_MERGES) if row["target"] == table]
                observations.extend(sample)
                if sample:
                    active.set()
                else:
                    active.clear()
                stop.wait(0.01)

        def optimize():
            fixture.ch(f"SYSTEM START MERGES {table}")
            fixture.ch(f"OPTIMIZE TABLE {table} FINAL")

        watcher = pool.submit(watch)
        merge = pool.submit(optimize)
        try:
            while not merge.done() and not active.wait(0.01):
                pass
            scans = [task for task in tasks if STYLES[task[0]] == table and task[1] == "scan"]
            analyst = [task for task in tasks if STYLES[task[0]] == table and task[1] != "scan"
                       and task[0] != "S1"]
            for repeat in range(WARM_RUNS + 1):
                rng.shuffle(scans)
                rng.shuffle(analyst)
                for task in [*scans, *analyst]:
                    if not active.is_set() or merge.done():
                        return
                    style, name = task
                    run("M2", task, repeat, oracle_results.get(style, {}).get(name))
        finally:
            try:
                merge.result()
            finally:
                stop.set()
                watcher.result()

    try:
        print("Timing merges-stopped queries.", flush=True)
        stable("M1")
        print("Checking sequential query overlap during merges.", flush=True)
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            for table in sorted(set(STYLES.values())):
                during_merge(table, pool)
        storage(fixture, packet, "M3", len(oracle))
        print("Timing queries after compaction.", flush=True)
        stable("M3")
    finally:
        already_failed = sys.exc_info()[0] is not None
        packet.obs["merge_samples"] = observations
        packet.sql["Active merge sampling"] = SAMPLE_MERGES
        packet.obs["query_failures"] = [query_id for query_id, record in records.items() if "failure" in record]
        try:
            collect_profiles(fixture, packet, {**records, **warmup_failures})
        except Exception as error:
            packet.obs["query_profile_failure"] = query_failure(fixture, error)
            if not already_failed:
                raise
        for (style, name), samples in outputs["M2"].items():
            qualified = []
            for sample in samples:
                interval = sample.get("query_log")
                witness = next((row for row in observations if interval and row["target"] == STYLES[style]
                                and interval["started_us"] <= row["observed_us"] <= interval["finished_us"]), None)
                sample["merge_overlap"] = witness
                if witness is not None:
                    qualified.append(sample)
            outputs["M2"][(style, name)] = qualified
        failed_warmups = {(record["moment"], record["style"]) for record in warmup_failures.values()}
        for moment, calls in outputs.items():
            classify(packet, moment, calls, failed_warmups)
        for field, summary in (("memory_usage", "peak_clickhouse_memory_bytes"),
                               ("read_rows", "peak_clickhouse_read_rows")):
            peaks = {}
            for query_id, record in records.items():
                profile = record.get("query_log")
                if profile is not None:
                    style = query_id.split("-")[3]
                    peaks[style] = max(peaks.get(style, 0), profile[field])
            packet.obs[summary] = peaks


def benchmark(fixture, packet, scope, oracle, deleted, predicted, visible, provider):
    install_view(fixture, scope, packet, provider)
    packet.obs["settings"].update(
        benchmark_harness_version=HARNESS_VERSION,
        warm_runs=WARM_RUNS, random_order_seed=RANDOM_SEED,
        client_timing="HTTPS request through result spool, with decoding and verification afterward",
        timed_account="fixture_admin", query_settings=QUERY_SETTINGS,
        m2_execution="one timed query and one table merge at a time",
    )
    measure(fixture, packet, scope, query_tasks(packet), oracle, deleted, predicted, visible)
