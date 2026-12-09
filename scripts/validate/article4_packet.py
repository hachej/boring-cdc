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
MISSING = "—"
QUERY_FIGURES = {"read_rows", "memory_usage"}
STABLE_WARM_RUNS = 5
BALANCED_WARMUP_HARNESS_VERSION = 2
STYLES = ("S0", "S1", "S2", "S2n", "S3")
ANALYST_QUERIES = ("A1", "A2", "A3", "A4")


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


def read_observation(path):
    return json.loads(path.read_text(), parse_float=Decimal)


def latency_tables(obs):
    tables = {}
    queries = obs["timings"].get("queries", {})
    if not any(results for styles in queries.values() for results in styles.values()):
        return tables
    names = ("scan", *ANALYST_QUERIES) if any(
        name in ANALYST_QUERIES for styles in queries.values() for results in styles.values() for name in results
    ) else ("scan",)
    tables["warm_latency"] = (
        "| Moment | Query | S0 | S1 | S2 | S2n | S3 |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: |",
        [(moment, name, *(styles.get(style, {}).get(name, {}).get("warm_median_s") for style in STYLES))
         for moment, styles in sorted(queries.items()) for name in names],
    )
    observed = [
        (moment, style, name, timing["first_observed_s"])
        for moment, styles in sorted(queries.items()) for style, results in sorted(styles.items())
        for name, timing in sorted(results.items()) if timing.get("first_observed_s") is not None
    ]
    if observed:
        tables["first_latency"] = (
            "| Moment | Style | Query | First observed seconds |",
            "| --- | --- | --- | ---: |", observed,
        )
    records = obs.get("timed_query_results", {})
    reads = []
    for style, timings in sorted(queries.get("M3", {}).items()):
        ids = timings.get("A3", {}).get("query_ids", [])
        if ids:
            samples = [(records.get(query_id, {}).get("query_log") or {}).get("read_rows") for query_id in ids]
            first, *warm = samples
            observed_warm = [value for value in warm if value is not None]
            reads.append((style, first, min(observed_warm, default=None), max(observed_warm, default=None)))
    if reads:
        tables["point_lookup_reads"] = (
            "| Style | First observed rows read | Warm min rows read | Warm max rows read |",
            "| --- | ---: | ---: | ---: |", reads,
        )
    return tables


def detailed_tables(obs):
    tables = {}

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
    failures = {query_id: obs["timed_query_results"][query_id] for query_id in obs.get("query_failures", [])}
    failures.update(obs.get("warmup_failures", {}))
    for query_id, record in sorted(failures.items()):
        profile = record.get("query_log") or {}
        rows.append((query_id, record["failure"]["type"], profile.get("exception_code"),
                     profile.get("memory_usage"), profile.get("read_rows")))
    if rows:
        tables["query_failures"] = (
            "| Query | Failure | ClickHouse exception code | Memory bytes | Rows read |",
            "| --- | --- | ---: | ---: | ---: |", rows,
        )
    return tables


def report_cell(value):
    if value is None:
        return MISSING
    if isinstance(value, (float, Decimal)):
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
        proven = has_naive_scan_proof(obs)
        predicted = obs["predicted_naive_items"]["key_count"] if proven else None
        rows = []
        for moment, results in sorted(obs["moments"].items()):
            for style, entry in sorted(results["styles"].items()):
                correctness = entry.get("correctness")
                if correctness:
                    wrong_items = correctness["wrong_items"] if style != "S2n" or proven else None
                    values = (correctness["rows"], correctness["duplicate_rows"], correctness["deleted_rows"],
                              correctness["wrong_non_toast"], wrong_items)
                else:
                    values = (entry["state"], MISSING, MISSING, MISSING, MISSING)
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
    tables.update(latency_tables(obs))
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
    return {name: [header, align, *("| " + " | ".join(report_cell(cell) for cell in row) + " |"
                                   for row in rows)]
            for name, (header, align, rows) in tables.items()}


def render(obs):
    if obs["mode"] == "schema":
        lines = ["# Live schema changes", "", f"Run result **{obs['result']}**.", ""]
        cases = obs.get("cases", {})
        for case, label in (("nullable", "Adding a nullable column"), ("incompatible", "Changing the column type")):
            if case in cases:
                evidence = cases[case]
                lines.append(f"- {label}. Capture {evidence['capture_behavior']} with `{evidence['code']}`.")
        if cases:
            lines += ["", next(iter(cases.values()))["operator_step"]]
        if obs["result"] == "fail":
            lines += ["", f"The run stopped at `{obs['stage']}`. See observation.json for the failure."]
        return "\n".join(lines) + "\n"

    detailed = obs.get("report_format") == 2
    title = "Article-scale ClickHouse destination evidence" if detailed else "ClickHouse destination evidence"
    lines = [f"# {title}", "", f"Run result **{obs['result']}**.", ""]
    if "scope" in obs:
        lines += ["The test made the generation live through a fixture selector because the product "
                  "has no promotion controller yet.", ""]
    control_description = (
        "C-full fills in unchanged items before writing each replacement row. C-naive writes the patch "
        "as a replacement row with NULL items when the patch leaves items unchanged."
        if detailed else "C-full models an upstream fill. C-naive models the obvious way of writing a patch as a replacement row."
    )
    lines += ["Both controls are synthetic test fixtures. Estuary was outside this experiment. "
              f"{control_description} S1 is a stale-read diagnostic.", ""]
    w = obs["workload"]
    seed = obs["storage"].get("postgres_seed")
    if seed:
        lines += [f"PostgreSQL recorded {seed['rows']} seeded orders with {seed['items_width']}-byte items.", ""]
    if "completed_mutation_transactions" in w:
        lines += [f"ClickHouse checkpointed {w['completed_mutation_transactions']} mutation transactions "
                  f"with {w['delivered_mutation_events']} events.", ""]
    if "connector_total_budget_bytes" in w:
        lines += [f"The fixture config allows {w['concurrent_backfill_budget_bytes']} bytes for concurrent "
                  f"backfill and {w['connector_total_budget_bytes']} bytes for total connector state. "
                  "The preflight records free space for the Docker and journal volumes.", ""]
    if detailed and "replay_spool_budget_bytes" in w and "docker_free_space_budget_bytes" in w:
        lines += [f"The replay spool budget was {w['replay_spool_budget_bytes']} bytes. "
                  f"The Docker free-space budget was {w['docker_free_space_budget_bytes']} bytes.", ""]
    if w.get("scale_reason"):
        lines += [w["scale_reason"], ""]
    t = obs["timings"]
    if not detailed and "bootstrap_s" in t:
        lines += [f"Bootstrap reached a complete anchor in {t['bootstrap_s']} seconds.", ""]
    if not detailed and "baseline_delivery_s" in t:
        lines += [f"Baseline delivery took {t['baseline_delivery_s']} seconds after that anchor.", ""]
    if not detailed and "capture_s" in t:
        lines += [f"The last mutation reached durable capture {t['capture_s']} seconds after the first "
                  f"mutation submission. The destination checkpoint reached it after {t['catch_up_s']} "
                  f"seconds. The fixture waited for each checkpoint before submitting the next transaction.", ""]
    if "capture_wait_s" in t:
        lines += [f"Waiting for PostgreSQL commits took {t['source_commit_wait_s']} seconds in total. "
                  f"Waiting for durable capture took {t['capture_wait_s']} seconds after those commits. "
                  f"Waiting for ClickHouse delivery took another {t['delivery_wait_s']} seconds.", ""]
    if "s3_full_scan_s" in t:
        lines += [f"The canonical cross-check took {t['s3_full_scan_s']} seconds during preflight.", ""]
    if detailed and "fixture_total_s" in t:
        lines += [f"Fixture wall time was {t['fixture_total_s']} seconds.", ""]
    if "unchanged_toast_cells" in obs:
        lines += [f"History contained {obs['unchanged_toast_cells']} unchanged-TOAST cells.", ""]
    if obs.get("moments"):
        lines += ["Correctness compares keyed rows with PostgreSQL. Wrong values count rows per key, "
                  "so duplicates can contribute. S0 reports raw canonical scan latency only.", ""]
        settings = obs.get("settings", {})
        provider = settings.get("s3_sql_provider")
        if provider == "probe-sql":
            lines += ["S3 timing uses a fixture SQL projection of the canonical query. "
                      "Python decoding supplies an independent correctness check.", ""]
        elif provider == "generated":
            lines += ["S3 timing uses the generated typed view. Python decoding supplies an independent "
                      "correctness check.", ""]
        if detailed:
            lines += ["M1 ran with merges stopped. M2 ran during a merge on the queried table. "
                      "M3 ran after merges completed. A dash marks an unavailable value.", ""]
        if has_naive_scan_proof(obs):
            lines += ["The keys with wrong C-naive items matched the predicted set.", ""]
        elif any(moment["styles"].get("S2n", {}).get("correctness") for moment in obs["moments"].values()):
            lines += ["Reporting wrong C-naive items requires per-scan proof against the predicted key set.", ""]
        warm_runs = recorded_warm_runs(obs)
        lines += [f"Compare query styles using the median of {warm_runs} warm repeats in randomized order "
                  "when all repeats qualified. Each recorded server query profile is keyed by its log comment.", ""]
    settings = obs.get("settings", {})
    version = settings.get("benchmark_harness_version")
    if version is not None:
        lines += [f"Benchmark harness version {version} scheduled a full projected warm-up scan of each "
                  "source for S2, S2n, and S3 before the randomized rounds.", ""]
    if obs.get("warmup_failures"):
        lines += ["A failed warm-up leaves that source's warm timings unqualified for the affected phase.", ""]
    m2 = t.get("queries", {}).get("M2")
    if m2 is not None:
        qualified_scans = sum(len(scan.get("query_ids", scan.get("merge_overlaps", [])))
                              for timings in m2.values() if (scan := timings.get("scan")))
        count_label = "scan" if qualified_scans == 1 else "scans"
        lines += [f"M2 recorded {qualified_scans} qualifying {count_label}, and any unobserved M2 timing "
                  "lacked recorded overlap with an active merge on the queried table.", ""]
    if detailed and obs.get("s3_view"):
        lines += [f"The generated view DDL has SHA-256 digest `{obs['s3_view']['ddl_sha256']}`.", ""]
    if detailed and (obs.get("query_failures") or obs.get("warmup_failures")):
        settings = obs.get("settings", {})
        query = settings.get("query_settings", {})
        deadlines = settings.get("deadlines_s", {})
        line = "The query failure table gives the available ClickHouse figures. See observation.json for the errors."
        lines += [line, ""]
        if "max_memory_usage" in query:
            lines += [f"The per-query memory limit was {query['max_memory_usage']} bytes.", ""]
        if "max_execution_time" in query:
            lines += [f"The server query time limit was {query['max_execution_time']} seconds.", ""]
        if "http_s" in deadlines:
            lines += [f"The client HTTP timeout was {deadlines['http_s']} seconds.", ""]
    if "target_projection" in obs:
        projection = obs["target_projection"]
        lines += [f"The target wall-time projection is {projection['wall_s']} seconds. It scales "
                  "phase rates from this probe and leaves the generated view and large-part readback "
                  "costs to the article-scale run.", ""]
    headings = {
        "correctness": "Correctness by merge phase and query style",
        "warm_latency": "Warm median query latency in seconds",
        "first_latency": "First-observed query latency",
        "point_lookup_reads": "M3 point lookup (A3) ClickHouse read_rows",
        "query_peaks": "Peak ClickHouse resource use by query style",
        "storage": "Storage before and after the merge",
        "delivery": "Bootstrap and delivery",
        "query_failures": "Query failures",
    }
    for name, table in readme_tables(obs).items():
        if name in headings:
            lines += [f"## {headings[name]}", ""]
        if name == "first_latency":
            if version is not None and version >= BALANCED_WARMUP_HARNESS_VERSION:
                reason = "First-observed figures are single samples and are listed separately from the warm medians."
            elif settings.get("m2_execution"):
                reason = ("First-observed figures reflect unequal cache conditions because the harness scanned "
                          "C-full before the timed rounds without equivalent scans of C-naive or S3.")
            else:
                reason = ("First-observed figures reflect cache conditions that the recorded run did not "
                          "equalize across query styles.")
            lines += [reason, ""]
        if detailed and name == "storage":
            lines += ["ClickHouse counts physical rows in active parts. PostgreSQL counts live orders.", ""]
        if detailed and name == "delivery":
            lines += ["Baseline delivery starts after bootstrap. The mutation rate includes serial submission, "
                      "capture, and delivery through the terminal fence.", ""]
        lines.extend([*table, ""])
    if obs["result"] == "fail":
        failure = obs.get("failure", {})
        lines += [f"The run stopped at `{obs['stage']}` with `{failure.get('type', 'run failure')}`. "
                  "The failure detail is in observation.json.", ""]
    return "\n".join(lines).rstrip() + "\n"


def validate_tables(readme, obs):
    expected = [line for table in readme_tables(obs).values() for line in table]
    actual = [line.strip() for line in readme.splitlines() if line.strip().startswith("|")]
    require(actual == expected, "README table cells differ from their named observation fields")


def stable_naive_scan_ids(moment):
    return [f"article4-timed-{moment}-S2n-scan-{repeat}" for repeat in range(STABLE_WARM_RUNS + 1)]


def validate_naive_scans(obs):
    prediction = obs["predicted_naive_items"]
    records = obs["timed_query_results"]
    timings = obs["timings"]["queries"]
    for moment in ("M1", "M3"):
        expected = stable_naive_scan_ids(moment)
        for query_id in expected:
            require(query_id in records, f"missing stable S2n scan {query_id}")
            require(records[query_id].get("verified") is True, f"unverified stable S2n scan {query_id}")
        require(timings[moment]["S2n"]["scan"]["query_ids"] == expected, f"wrong stable S2n scan index for {moment}")

    m2_scan = timings.get("M2", {}).get("S2n", {}).get("scan", {})
    for query_id in m2_scan.get("query_ids", []):
        require(query_id in records, f"missing observed M2 S2n scan {query_id}")

    for query_id, record in records.items():
        if not re.fullmatch(r"article4-timed-M[123]-S2n-scan-\d+", query_id):
            continue
        if record.get("verified") is True:
            result = record["correctness"]
            require(record["query_id"] == query_id, f"wrong recorded S2n scan ID {query_id}")
            require(result["wrong_items_keys_sha256"] == prediction["keys_sha256"],
                    f"S2n wrong-key digest differs from prediction for {query_id}")
            require(result["wrong_items"] == result["null_items"] == prediction["key_count"],
                    f"S2n wrong-item count differs from prediction for {query_id}")


def has_naive_scan_proof(obs):
    if obs.get("gates", {}).get("naive_wrong_items_keys_match") is not True:
        return False
    validate_naive_scans(obs)
    return True


def recorded_warm_runs(obs):
    warm_runs = obs.get("settings", {}).get("warm_runs")
    require(type(warm_runs) is int and warm_runs > 0, "missing or invalid settings.warm_runs")
    return warm_runs


def validate_run_evidence(obs, sql):
    records = obs.get("timed_query_results")
    detailed = obs.get("report_format") == 2
    passed = obs["result"] == "pass"
    proven = has_naive_scan_proof(obs)
    if passed and (
        (detailed and obs["mode"] == "full") or "predicted_naive_items" in obs
        or records is not None or obs.get("settings", {}).get("m2_execution")
    ):
        require(proven, "missing predicted S2n wrong-key proof")
    if obs.get("moments") or obs["timings"].get("queries"):
        recorded_warm_runs(obs)
    if records is not None and passed:
        failures = set(obs.get("query_failures", []))
        for query_id, record in records.items():
            if query_id in failures:
                require(record.get("verified") is not True and record["failure"]["resource_limit"] is True,
                        f"unclassified timed query failure: {query_id}")
                profile = record["query_log"]
                require(profile is None or QUERY_FIGURES <= profile.keys(),
                        f"incomplete timed query failure attribution: {query_id}")
            else:
                require(record.get("verified") is True and QUERY_FIGURES <= record["query_log"].keys(),
                        f"incomplete timed query attribution: {query_id}")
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


def validate(root, secrets=(), *, check_readme=True):
    paths = inventory(root)
    require(CORE | {"manifest.json"} <= paths.keys(), "missing required packet files")
    scan(paths, secrets)
    manifest = json.loads(paths.pop("manifest.json").read_text())
    actual = {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in paths.items()}
    require(manifest["files"] == actual, "packet inventory or digest mismatch")
    obs = read_observation(paths["observation.json"])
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
    validate_run_evidence(obs, paths["queries.sql"].read_text())
    if check_readme:
        readme = paths["README.md"].read_bytes()
        validate_tables(readme.decode("utf-8"), obs)
        require(readme == render(obs).encode("utf-8"), "README prose differs from its named observation fields")
    return obs


def refresh_readme(root):
    obs = validate(root, check_readme=False)
    content = render(obs).encode("utf-8")
    manifest_path = root / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["files"]["README.md"] = hashlib.sha256(content).hexdigest()
    manifest["readme_renderer_sha256"] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    (root / "README.md").write_bytes(content)
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--refresh-readme", action="store_true", help="regenerate README.md and its manifest digest")
    parser.add_argument("packet", type=Path, nargs="+")
    args = parser.parse_args()
    for packet in args.packet:
        try:
            if args.refresh_readme:
                refresh_readme(packet)
            observation = validate(packet)
        except (OSError, ValueError, KeyError, TypeError) as error:
            parser.exit(1, f"Invalid Article 4 packet {packet}: {error}\n")
        print(f"Article 4 packet verified ({observation['result']} run): {packet}")


if __name__ == "__main__":
    main()
