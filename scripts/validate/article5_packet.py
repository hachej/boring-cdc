#!/usr/bin/env python3
"""Verify Article 5 packet inventory, redaction, and README attribution."""

import argparse
import hashlib
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from scripts.validate.article4_packet import inventory, require, scan  # noqa: E402


SCENARIOS = {
    "S1": "Baseline fan-out",
    "S2": "Independent destination outages",
    "S3": "Late archive attachment",
    "S4": "Expired replay and recovery",
    "control": "Independent captures control",
}


def table(heading, fields, rows):
    return [heading, "", "| " + " | ".join(fields) + " |",
            "| " + " | ".join(["---"] * len(fields)) + " |",
            *("| " + " | ".join("—" if value is None else str(value) for value in row) + " |"
              for row in rows), ""]


def render(obs):
    lines = [f"# {SCENARIOS[obs['scenario']]}", "", f"Run result **{obs['result']}**.", ""]
    if "storage" in obs and "postgres_seed" in obs["storage"]:
        seed = obs["storage"]["postgres_seed"]
        lines += [f"PostgreSQL seeded {seed['rows']} orders with {seed['items_width']}-byte items.", ""]
    if obs.get("scale_reason"):
        lines += [obs["scale_reason"], ""]
    if obs.get("sizing_probe"):
        probe = obs["sizing_probe"]
        lines += [f"The sizing probe used {probe['seed_rows']} orders. Bootstrap took {probe['bootstrap_s']} seconds "
                  f"and the slower baseline delivery took {probe['baseline_delivery_s']} seconds. "
                  f"Its fixture took {probe['full_fixture_s']} seconds and wrote {probe['archive_bytes']} archive bytes.", ""]
    if obs.get("scope"):
        lines += ["The fixture supplied the ClickHouse generation selector. Archive publication and "
                  "its checkpoints came from the connector.", ""]
    if obs["scenario"] == "control" and obs.get("source", {}).get("Baseline", {}).get("slot_count") == 2:
        lines += ["Both instances ran Boring CDC with separate PostgreSQL slots and separate journals. "
                  "The slots share the PostgreSQL WAL files, so the maximum retained-WAL distance "
                  "describes the combined span.", ""]
    if obs.get("retention"):
        r = obs["retention"]
        recovered = obs.get("gates", {}).get("Final archive matches PostgreSQL") is True
        recovery = " Recovery used a fresh state, logical slot and archive root." if recovered else ""
        lines += [f"The replay window was {r['window_ms']} ms. The paused archive kept its journal "
                  f"pin until confirmed detach. Retained payload changed from {r['before_payload_bytes']} "
                  f"bytes to {r['after_payload_bytes']} bytes across GC. The attach was refused with "
                  f"code {r['refusal_code']}.{recovery}", ""]
    if obs.get("late_attach"):
        a = obs["late_attach"]
        same = " The slot, capture epoch, and stored bootstrap proof remained the same." if a["before"] == a["after"] else ""
        lines += [f"Snapshot-query calls were {a['queries_before']} before attachment and "
                  f"{a['queries_after']} after catch-up.{same}", ""]
    if obs.get("timings"):
        lines += table("## Time", ("Phase", "Seconds"), obs["timings"].items())
    if obs.get("correctness"):
        lines += table("## Correctness", ("Read", "Rows", "Missing keys", "Extra keys", "Wrong rows", "Duplicates"),
                       [(name, *(found[key] for key in ("rows", "missing", "extra", "wrong", "duplicates")))
                        for name, found in obs["correctness"].items()])
    if obs.get("source"):
        lines += table("## Source", ("Phase", "Logical slots", "Maximum retained WAL bytes",
                                     "Decoded transactions", "Decoded bytes"),
                       [(phase, v["slot_count"], v["max_retained_wal_bytes"],
                         v.get("decoded_transactions"), v.get("decoded_bytes"))
                        for phase, v in obs["source"].items()])
    if obs.get("workload_decoding"):
        decoding = obs["workload_decoding"]
        lines += [f"Across all slots, the workload interval added {decoding['decoded_transactions']} decoded "
                  f"transactions and {decoding['decoded_bytes']} decoded bytes in PostgreSQL's slot counters.", ""]
    if obs.get("clickhouse_history"):
        lines += table("## ClickHouse physical history", ("Read", "Rows", "Unique events", "Duplicate events"),
                       [(name, value["physical_rows"], value["unique_events"], value["duplicate_events"])
                        for name, value in obs["clickhouse_history"].items()])
    if obs.get("local_bytes"):
        lines += table("## Local bytes", ("Measurement", "Bytes"), obs["local_bytes"].items())
    if obs.get("outage_samples"):
        lines += table("## Checkpoints during outages",
                       ("Outage", "Seconds", "Head", "ClickHouse checkpoint", "Archive checkpoint",
                        "ClickHouse lag", "Archive lag", "Slot restart LSN", "Retained WAL bytes", "Journal bytes"),
                       [(phase, s["elapsed_s"], s["head"], s["clickhouse"], s["archive"],
                         s["clickhouse_lag"], s["archive_lag"], s["restart_lsn"], s["retained_wal_bytes"], s["journal_bytes"])
                        for phase, samples in obs["outage_samples"].items() for s in samples])
    if obs.get("operator_steps"):
        lines += ["## Observed operator steps", "", *(f"- {step}" for step in obs["operator_steps"]), ""]
    if obs["result"] == "fail":
        lines += [f"The run stopped at the {obs['stage']} stage.", ""]
        if obs.get("failure"):
            lines += [" ".join(obs["failure"]["detail"].split()), ""]
    return "\n".join(lines).rstrip() + "\n"


def validate(root, secrets=(), *, check_readme=True):
    paths = inventory(root)
    require({"README.md", "manifest.json", "observation.json", "queries.sql"} <= paths.keys(),
            "missing required packet files")
    scan(paths, secrets)
    manifest = json.loads(paths.pop("manifest.json").read_text())
    actual = {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in paths.items()}
    require(manifest["files"] == actual, "packet inventory or digest mismatch")
    obs = json.loads(paths["observation.json"].read_text())
    require(obs["scenario"] in SCENARIOS, "unknown scenario")
    require(obs["result"] in {"pass", "fail"}, "invalid packet result")
    require((obs["result"] == "pass") == (obs["exit_code"] == 0), "invalid packet exit code")
    if obs["result"] == "pass":
        require(obs["gates"] and all(v is True for v in obs["gates"].values()), "one or more run gates failed")
    if check_readme:
        require(paths["README.md"].read_bytes() == render(obs).encode(), "README differs from the observed fields")
    return obs


def refresh_readme(root):
    obs = validate(root, check_readme=False)
    rendered = render(obs).encode()
    manifest_path = root / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["files"]["README.md"] = hashlib.sha256(rendered).hexdigest()
    manifest["readme_renderer_sha256"] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    (root / "README.md").write_bytes(rendered)
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--refresh-readme", action="store_true", help="render the README from unchanged observations")
    parser.add_argument("packets", type=Path, nargs="+")
    args = parser.parse_args()
    for root in args.packets:
        try:
            if args.refresh_readme:
                refresh_readme(root)
            obs = validate(root)
        except (OSError, ValueError, TypeError, KeyError) as error:
            parser.exit(1, f"Invalid Article 5 packet {root}: {error}\n")
        print(f"Article 5 packet verified ({obs['result']} run): {root}")


if __name__ == "__main__":
    main()
