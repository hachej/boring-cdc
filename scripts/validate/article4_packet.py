#!/usr/bin/env python3
"""Verify Article 4 packet inventory, disclosure, and numeric provenance."""

import argparse
import hashlib
import json
import re
from decimal import Decimal
from pathlib import Path


CORE = {"README.md", "workload.json", "queries.sql", "samples/index.json",
        "storage.json", "timings.json", "observation.json"}
SECRET = re.compile(
    r"(?i)(?:postgres(?:ql)?://|(?:https?|clickhouse)://[^\s/\"@]+@|"
    r"-----BEGIN [A-Z ]*PRIVATE KEY-----|\b(?:gh[pousr]_[a-z0-9]{20,}|"
    r"sk-[a-z0-9_-]{20,}|(?:AKIA|ASIA)[A-Z0-9]{16}|eyJ[\w-]+\.eyJ[\w-]+\.[\w-]+|"
    r"bearer\s+[a-z0-9_.-]{12,})\b|"
    r"(?:password|passwd|secret|api[_-]?key|confirm[_-]?token)[\"']?\s*[=:]\s*"
    r"[\"']?[a-z0-9_./+-]{8,})"
)
NUMBER = re.compile(r"(?<![\w.])-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?(?!\w|,\d)")
MISSING = "—"
QUERY_FIGURES = {"read_rows", "memory_usage"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def inventory(root):
    paths = {}
    for path in sorted(root.rglob("*")):
        require(not path.is_symlink(), "packet contains a symlink")
        if path.is_file():
            paths[path.relative_to(root).as_posix()] = path
    return paths


def scan(paths, secrets=()):
    for name, path in paths.items():
        content = path.read_text()
        require(not SECRET.search(content), f"credential-like text in {name}")
        require(not any(secret and secret in content for secret in secrets),
                f"generated credential in {name}")


def numbers(value):
    if isinstance(value, dict):
        for item in value.values():
            yield from numbers(item)
    elif isinstance(value, list):
        for item in value:
            yield from numbers(item)
    elif isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
        yield Decimal(str(value))


def detailed_tables(obs):
    tables = {}
    queries = obs["timings"].get("queries", {})
    if queries:
        rows = []
        for moment, styles in sorted(queries.items()):
            for style, results in sorted(styles.items()):
                if style == "S0":
                    continue
                for query in ("A1", "A2", "A3", "A4"):
                    timing = results.get(query, {})
                    rows.append((moment, style, query, timing.get("first_observed_s"),
                                 timing.get("warm_median_s")))
        if rows:
            tables["analyst_latency"] = (
                "| Moment | Style | Analyst query | First observed seconds | Warm median seconds |",
                "| --- | --- | --- | ---: | ---: |", rows,
            )
        scans = []
        for moment, styles in sorted(queries.items()):
            if "S0" in styles:
                scan = styles["S0"].get("scan", {})
                scans.append((moment, scan.get("first_observed_s"), scan.get("warm_median_s")))
        if scans:
            tables["raw_latency"] = (
                "| Moment | Raw canonical scan first observed seconds | Warm median seconds |",
                "| --- | ---: | ---: |", scans,
            )

    memory = obs.get("peak_clickhouse_memory_bytes", {})
    reads = obs.get("peak_clickhouse_read_rows", {})
    if memory or reads:
        tables["query_peaks"] = (
            "| Style | Peak ClickHouse query memory bytes | Peak rows read by a query |",
            "| --- | ---: | ---: |",
            [(style, memory.get(style), reads.get(style)) for style in sorted(memory.keys() | reads.keys())],
        )

    rows = []
    for moment, label in (("M1", "Before merge"), ("M3", "After merge")):
        storage = obs["storage"].get(moment, {})
        for key, name in (("boring_cdc.event_history_v1", "History"), ("bench.orders_full", "C-full"),
                          ("bench.orders_naive", "C-naive"), ("postgresql", "PostgreSQL")):
            if entry := storage.get(key):
                ratio = storage.get("history_rows_per_live_row") if name == "History" else None
                rows.append((label, name, entry["bytes"], entry["rows"], entry.get("parts"), ratio))
    if rows:
        tables["storage"] = (
            "| Moment | Relation | Bytes | Rows | Active parts | History rows per live order |",
            "| --- | --- | ---: | ---: | ---: | ---: |", rows,
        )

    rates, timings = obs.get("rates", {}), obs["timings"]
    rows = [(label, timings[time_key], rates.get(rate_key)) for label, time_key, rate_key in (
        ("Bootstrap", "bootstrap_s", "bootstrap_rows_per_s"),
        ("Baseline delivery", "baseline_delivery_s", "baseline_delivery_rows_per_s"),
        ("Mutations through the terminal fence", "catch_up_s", "mutation_events_per_s"),
        ("Waiting for mutation delivery", "delivery_wait_s", "mutation_delivery_wait_events_per_s"),
    ) if time_key in timings]
    if rows:
        tables["delivery"] = (
            "| Phase | Seconds | Rows or events per second |",
            "| --- | ---: | ---: |", rows,
        )

    rows = []
    for query_id in sorted(obs.get("query_failures", [])):
        record = obs["timed_query_results"][query_id]
        profile = record.get("query_log") or {}
        rows.append((query_id, record["failure"]["type"], profile.get("exception_code"),
                     profile.get("memory_usage"), profile.get("read_rows")))
    if rows:
        tables["query_failures"] = (
            "| Query | Failure | ClickHouse exception code | Memory bytes | Rows read |",
            "| --- | --- | ---: | ---: | ---: |", rows,
        )
    return tables


def report_cell(value, detailed):
    if detailed and value is None:
        return MISSING
    if detailed and isinstance(value, (float, Decimal)):
        return format(Decimal(str(value)), "f")
    return str(value)


def readme_tables(obs):
    tables = {}
    detailed = obs.get("report_format") == 2
    if "sizing" in obs:
        tables["sizing"] = (
            "| Probe seed rows | Bootstrap s | Baseline delivery s | Mutation catch-up s | History parts | Seed relation bytes |",
            "| ---: | ---: | ---: | ---: | ---: | ---: |",
            [tuple(probe[field] for field in ("seed_rows", "bootstrap_s", "baseline_delivery_s", "catch_up_s",
                                             "history_parts", "postgres_seed_bytes"))
             for probe in obs["sizing"]["probes"]],
        )
    if obs.get("moments"):
        predicted = obs.get("predicted_naive_items", {}).get("key_count")
        rows = []
        for moment, results in sorted(obs["moments"].items()):
            for style, entry in sorted(results["styles"].items()):
                correctness = entry.get("correctness")
                values = tuple(correctness[field] for field in (
                    "rows", "duplicate_rows", "deleted_rows", "wrong_non_toast", "wrong_items"
                )) if correctness else (entry["state"], MISSING, MISSING, MISSING, MISSING)
                expected = (predicted if style == "S2n" else None,) if detailed else ()
                rows.append((moment, style, *values, *expected))
        heading = "| Moment | Style | Rows | Duplicate rows | Deleted rows | Wrong non-TOAST | Wrong items |"
        alignment = "| --- | --- | ---: | ---: | ---: | ---: | ---: |"
        if detailed:
            heading += " Predicted C-naive wrong items |"
            alignment += " ---: |"
        tables["correctness"] = (
            heading, alignment, rows,
        )
    if detailed:
        tables.update(detailed_tables(obs))
    if not detailed and "peak_clickhouse_memory_bytes" in obs:
        tables["query_memory"] = (
            "| Style | Peak ClickHouse query memory bytes |",
            "| --- | ---: |", sorted(obs["peak_clickhouse_memory_bytes"].items()),
        )
    if not detailed and "rates" in obs:
        tables["rates"] = (
            "| Delivery phase | Observed rows or events per second |",
            "| --- | ---: |",
            [(label, obs["rates"][field]) for label, field in (
                ("Bootstrap rows", "bootstrap_rows_per_s"),
                ("Baseline delivery rows", "baseline_delivery_rows_per_s"),
                ("Serial mutation delivery events", "mutation_events_per_s"),
                ("Mutation delivery wait events", "mutation_delivery_wait_events_per_s"),
            )],
        )
    if "target_projection" in obs:
        tables["target_projection"] = (
            "| Target phase | Projected seconds |",
            "| --- | ---: |", sorted(obs["target_projection"]["phase_s"].items()),
        )
    return {name: [header, align, *("| " + " | ".join(report_cell(cell, detailed) for cell in row) + " |"
                                   for row in rows)]
            for name, (header, align, rows) in tables.items()}


def validate_tables(readme, obs):
    expected = [line for table in readme_tables(obs).values() for line in table]
    actual = [line.strip() for line in readme.splitlines() if line.strip().startswith("|")]
    require(actual == expected, "README table cells differ from their named observation fields")


def validate_run_evidence(obs, sql):
    records = obs.get("timed_query_results")
    detailed = obs.get("report_format") == 2
    passed = obs["result"] == "pass"
    if records is not None and passed:
        failures = set(obs.get("query_failures", []))
        for query_id, record in records.items():
            if detailed and query_id in failures:
                require(not record.get("verified") and record["failure"]["resource_limit"] is True,
                        f"unclassified timed query failure: {query_id}")
                profile = record["query_log"]
                require(profile is None or QUERY_FIGURES <= profile.keys(),
                        f"incomplete timed query failure attribution: {query_id}")
            else:
                require(record.get("verified") and QUERY_FIGURES <= record["query_log"].keys(),
                        f"incomplete timed query attribution: {query_id}")
        if detailed:
            require(failures <= records.keys(), "query failure is missing its record")

    view = obs.get("s3_view")
    if detailed and passed and obs["mode"] == "full":
        require(bool(view), "missing generated view evidence")
    if view is not None:
        require(isinstance(view["generator_command_template"], str) and bool(view["generator_command_template"]),
                "missing generated view command template")
        _, marker, body = sql.partition("-- S3 view DDL (generated)\n")
        require(bool(marker), "missing generated view DDL")
        ddl = body.split("\n\n-- ", 1)[0].rstrip()
        require(hashlib.sha256(ddl.encode()).hexdigest() == view["ddl_sha256"],
                "generated view DDL digest mismatch")


def validate(root, secrets=()):
    paths = inventory(root)
    require(CORE | {"manifest.json"} <= paths.keys(), "missing required packet files")
    scan(paths, secrets)
    manifest = json.loads(paths.pop("manifest.json").read_text())
    actual = {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in paths.items()}
    require(manifest["files"] == actual, "packet inventory or digest mismatch")
    obs = json.loads(paths["observation.json"].read_text(), parse_float=Decimal)
    require(obs["result"] in {"pass", "fail"}, "invalid packet result")
    require((obs["result"] == "pass") == (obs["exit_code"] == 0), "invalid packet exit code")
    for section in ("workload", "storage", "timings"):
        require(obs[section] == json.loads(paths[f"{section}.json"].read_text(), parse_float=Decimal),
                f"{section} disagrees with observation")
    samples = json.loads(paths["samples/index.json"].read_text())
    require(set(samples) == {name for name in paths if name.startswith("samples/")}
            - {"samples/index.json"}, "sample inventory mismatch")
    if obs["result"] == "pass" and obs["mode"] != "schema":
        require({"samples/raw.json", "samples/canonical.json", "samples/decoded.json"} <= paths.keys(),
                "missing successful-run samples")
        require(bool(paths["queries.sql"].read_text().strip()), "missing benchmark SQL")
        require(obs["gates"] and all(obs["gates"].values()), "one or more run gates failed")
    readme = paths["README.md"].read_text()
    validate_tables(readme, obs)
    validate_run_evidence(obs, paths["queries.sql"].read_text())
    available = set(numbers(obs))
    prose = re.sub(r"(?<=\d),(?=\d{3}\b)", "", readme)
    missing = {token for token in NUMBER.findall(prose) if Decimal(token) not in available}
    require(not missing, f"README numbers missing from observation: {', '.join(sorted(missing))}")
    return obs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("packet", type=Path)
    args = parser.parse_args()
    try:
        observation = validate(args.packet)
    except (OSError, ValueError, KeyError, TypeError) as error:
        parser.exit(1, f"Invalid Article 4 packet: {error}\n")
    print(f"Article 4 packet verified ({observation['result']} run): {args.packet}")


if __name__ == "__main__":
    main()
