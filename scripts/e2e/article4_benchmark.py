"""Measure current-state and analyst queries on the same delivered data."""

import collections
import concurrent.futures
import random
import statistics
import threading
import time

from article4_fixture import HISTORY, check, seconds
from article4_queries import FULL, NAIVE, canonical, compare, digest, items_hash, matches, s3_rows


STYLES = {"S0": HISTORY, "S1": FULL, "S2": FULL, "S2n": NAIVE, "S3": HISTORY}
TABLE_FILTER = ("(database, table) IN (('boring_cdc','event_history_v1'),"
                "('bench','orders_full'),('bench','orders_naive'))")
WARM_RUNS = 5
RANDOM_SEED = 41302
SAMPLE_MERGES = f"""
SELECT concat(database,'.',table) AS target, result_part_name,
       toUnixTimestamp64Micro(now64(6)) AS observed_us, num_parts
FROM system.merges WHERE {TABLE_FILTER}
"""
MERGE_QUERY_LOG = """
SELECT query_id, toUnixTimestamp64Micro(query_start_time_microseconds) AS started_us,
       toUnixTimestamp64Micro(event_time_microseconds) AS finished_us
FROM system.query_log WHERE type='QueryFinish' AND startsWith(query_id,'article4-M2-')
"""
ANALYST_SQL = {
    "A1": "SELECT status, count() AS orders FROM ({source}) GROUP BY status ORDER BY status",
    "A2": "SELECT status, sum(amount_cents) AS cents FROM ({source}) GROUP BY status ORDER BY status",
    "A3": "SELECT id, status, amount_cents, lower(hex(MD5(items))) AS items_md5 FROM ({source}) WHERE id=1",
    "A4": "SELECT countIf(isNull(items) OR empty(items)) AS null_or_empty FROM ({source})",
}


def control_source(style):
    table = STYLES[style]
    final = " FINAL" if style != "S1" else ""
    return f"SELECT id, status, amount_cents, items FROM {table}{final} WHERE is_deleted=0"


def analyst_result(name, rows):
    if name == "A1":
        counts = collections.Counter(row["status"] for row in rows)
        return [{"status": status, "orders": count} for status, count in sorted(counts.items())]
    if name == "A2":
        totals = collections.Counter()
        for row in rows:
            totals[row["status"]] += row["amount_cents"]
        return [{"status": status, "cents": cents} for status, cents in sorted(totals.items())]
    if name == "A3":
        return [{"id": row["id"], "status": row["status"], "amount_cents": row["amount_cents"],
                 "items_md5": items_hash(row["items"])} for row in rows if row["id"] == 1]
    return [{"null_or_empty": sum(row["items"] in (None, "") for row in rows)}]


def oracle_analyst_results(oracle):
    rows = [{"id": k, "status": status, "amount_cents": amount, "items": None}
            for k, (status, amount, _) in oracle.items()]
    status, amount, md5 = oracle[1]
    return {
        "A1": analyst_result("A1", rows),
        "A2": analyst_result("A2", rows),
        "A3": [{"id": 1, "status": status, "amount_cents": amount, "items_md5": md5}],
        "A4": [{"null_or_empty": sum(row[2] == items_hash("") for row in oracle.values())}],
    }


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
    tasks = {"S0": ["scan"], **{style: ["scan", *ANALYST_SQL] for style in STYLES if style != "S0"}}
    for style in ("S1", "S2", "S2n"):
        source = control_source(style)
        packet.sql[f"{style} scan"] = source
        for name, template in ANALYST_SQL.items():
            packet.sql[f"{style} {name}"] = template.format(source=source)
    # Exact live input for each S3 query is the canonical SQL already in the packet.
    for name, template in ANALYST_SQL.items():
        packet.sql[f"S3 {name} (Python equivalent, decoded_orders is in memory)"] = (
            "-- " + template.format(source="SELECT id,status,amount_cents,items FROM decoded_orders")
        )
    return [(style, name) for style, names in tasks.items() for name in names]


def execute(fixture, scope, task, query_id):
    style, name = task
    started = time.monotonic()
    if style == "S0":
        rows = canonical(fixture, scope, query_id)
    elif style == "S3":
        rows = s3_rows(fixture, scope, query_id)
        if name != "scan":
            rows = analyst_result(name, rows)
    else:
        source = control_source(style)
        sql = source if name == "scan" else ANALYST_SQL[name].format(source=source)
        rows = fixture.rows(sql, query_id=query_id, runtime=False)
    elapsed = seconds(time.monotonic() - started)
    return rows, elapsed


def summarize(packet, moment, calls, oracle, deleted, overlap=None):
    timings = packet.obs["timings"].setdefault("queries", {}).setdefault(moment, {})
    out = packet.obs.setdefault("moments", {}).setdefault(moment, {"styles": {}})
    for style in STYLES:
        style_out = out["styles"][style] = {"state": "unobserved" if moment == "M2" else "not measured"}
        timings[style] = {}
        for (tested_style, name), samples in calls.items():
            if tested_style != style or not samples:
                continue
            rows = samples[0]["rows"]
            if name == "scan":
                style_out["state"] = "latency only" if style == "S0" else "observed"
                if style != "S0":
                    style_out["correctness"] = compare(rows, oracle, deleted)
            else:
                style_out.setdefault("analyst_results", {})[name] = rows
            first = samples[0]["elapsed"]
            warm = [sample["elapsed"] for sample in samples[1:]]
            record = {"first_observed_s": first, "warm_samples_s": warm,
                      "warm_median_s": statistics.median(warm) if len(warm) == WARM_RUNS else None,
                      "warm_range_s": [min(warm), max(warm)] if warm else None,
                      "returned_rows": len(rows),
                      "all_sample_row_counts_match": all(sample["row_count"] == len(rows) for sample in samples)}
            if name != "scan":
                record["stable_outputs"] = all(sample["output_sha256"] == samples[0]["output_sha256"]
                                               for sample in samples)
            if overlap is not None:
                record["merge_overlaps"] = [overlap[sample["query_id"]] for sample in samples]
            timings[style][name] = record
    return out


def measure(fixture, packet, scope, moment, tasks, oracle, deleted, probe=False):
    rng = random.Random(RANDOM_SEED)
    calls = collections.defaultdict(list)
    for repeat in range(1 if probe else WARM_RUNS + 1):
        order = list(tasks)
        rng.shuffle(order)
        for style, name in order:
            query_id = f"article4-{moment}-{style}-{name}-{repeat}"
            rows, elapsed = execute(fixture, scope, (style, name), query_id)
            output_digest = digest(rows) if name != "scan" else None
            previous = calls[(style, name)]
            previous.append({"rows": rows if not previous else None, "elapsed": elapsed,
                             "query_id": query_id, "row_count": len(rows), "output_sha256": output_digest})
    return summarize(packet, moment, calls, oracle, deleted)


def measure_merges(fixture, packet, scope, tasks, oracle, deleted):
    packet.sql.update({"Active merge sampling": SAMPLE_MERGES, "M2 query time boundaries": MERGE_QUERY_LOG})
    merged_tables = sorted(set(STYLES.values()))
    observations = []
    calls = collections.defaultdict(list)
    stop = threading.Event()

    def poll_merges():
        while not stop.is_set():
            observations.extend(fixture.rows(SAMPLE_MERGES))
            stop.wait(0.005)

    def optimize(table):
        fixture.ch(f"SYSTEM START MERGES {table}")
        fixture.ch(f"OPTIMIZE TABLE {table} FINAL")

    def run_query(task, repeat):
        style, name = task
        query_id = f"article4-M2-{style}-{name}-{repeat}"
        rows, elapsed = execute(fixture, scope, task, query_id)
        return {
            "rows": rows, "elapsed": elapsed, "query_id": query_id, "row_count": len(rows),
            "output_sha256": digest(rows) if name != "scan" else None,
        }

    workers = len(merged_tables) + len(STYLES) + 1
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        watcher = pool.submit(poll_merges)
        futures = {table: pool.submit(optimize, table) for table in merged_tables}
        try:
            rng = random.Random(RANDOM_SEED)
            scans = [(style, name) for style, name in tasks if name == "scan"]
            rng.shuffle(scans)
            first = {task: pool.submit(run_query, task, 0) for task in scans}
            for repeat in range(WARM_RUNS + 1):
                order = list(tasks)
                rng.shuffle(order)
                for task in order:
                    if repeat == 0 and task in first:
                        continue
                    if not futures[STYLES[task[0]]].done():
                        calls[task].append(run_query(task, repeat))
            for task, future in first.items():
                calls[task].insert(0, future.result())
            for future in futures.values():
                future.result()
        finally:
            stop.set()
            watcher.result()
    packet.obs["merge_samples"] = observations
    fixture.ch("SYSTEM FLUSH LOGS")
    intervals = {row["query_id"]: row for row in fixture.rows(MERGE_QUERY_LOG)}
    qualified = collections.defaultdict(list)
    overlap = {}
    attempted = {}
    for task, samples in calls.items():
        for sample in samples:
            query_id = sample["query_id"]
            interval = intervals.get(query_id)
            witnesses = [row for row in observations if row["target"] == STYLES[task[0]]
                         and interval and interval["started_us"] <= row["observed_us"] <= interval["finished_us"]]
            attempted[query_id] = {"query_interval": interval, "overlap": bool(witnesses)}
            if witnesses:
                qualified[task].append(sample)
                overlap[query_id] = {**interval, "merge_sample": witnesses[0]}
    packet.obs["merge_query_attempts"] = attempted
    return summarize(packet, "M2", qualified, oracle, deleted, overlap)


def enforce_controls(packet, moment, result):
    gates = packet.obs["gates"]
    for style in ("S2", "S2n", "S3"):
        evidence = result["styles"][style].get("correctness")
        if evidence is not None:
            gates[f"{moment}_{style}_oracle"] = passes = matches(evidence, items=style != "S2n")
            check(passes, f"{moment} {style} disagrees with PostgreSQL")
        observed = result["styles"][style].get("analyst_results", {})
        if style in {"S2", "S3"} and observed:
            expected = packet.obs["oracle_analyst_results"]
            gates[f"{moment}_{style}_analyst"] = passes = all(rows == expected[name]
                                                              for name, rows in observed.items())
            check(passes, f"{moment} {style} analyst result disagrees with PostgreSQL")


def benchmark(fixture, packet, scope, oracle, deleted, probe):
    packet.obs["settings"].update(warm_runs=WARM_RUNS, random_order_seed=RANDOM_SEED,
                                  client_timing="HTTPS request through consumed result",
                                  m2_first_scans_concurrent=True)
    packet.obs["oracle_analyst_results"] = oracle_analyst_results(oracle)
    tasks = query_tasks(packet)
    if probe:
        tasks = [("S2", "scan"), ("S2n", "scan")]
    result = measure(fixture, packet, scope, "M1", tasks, oracle, deleted, probe)
    enforce_controls(packet, "M1", result)
    if probe:
        return
    result = measure_merges(fixture, packet, scope, tasks, oracle, deleted)
    enforce_controls(packet, "M2", result)
    storage(fixture, packet, "M3", len(oracle))
    result = measure(fixture, packet, scope, "M3", tasks, oracle, deleted)
    enforce_controls(packet, "M3", result)
