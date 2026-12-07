"""Write a self-contained, credential-scanned Article 4 packet."""

import hashlib
import importlib.util
import json
import shutil
import subprocess
from pathlib import Path


REPO = Path(__file__).resolve().parents[2]
VALIDATOR = REPO / "scripts/validate/article4_packet.py"
spec = importlib.util.spec_from_file_location("validate_article4_packet", VALIDATOR)
validator = importlib.util.module_from_spec(spec)
spec.loader.exec_module(validator)


def dump(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


class Packet:
    def __init__(self, path, mode, commands, inputs):
        self.root = path
        self.root.mkdir(parents=True)
        (self.root / "samples").mkdir()
        self.obs = {"mode": mode, "workload": {}, "storage": {}, "timings": {}, "gates": {}}
        self.manifest = {
            "git_commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
            "command_templates": commands,
            "input_sha256": {name: sha256(REPO / name) for name in inputs},
            "images": {},
            "tools": {},
        }
        self.sql = {}

    def sample(self, name, value):
        dump(self.root / "samples" / f"{name}.json", value)

    def seal(self, secrets=()):
        for section in ("workload", "storage", "timings"):
            dump(self.root / f"{section}.json", self.obs[section])
        dump(self.root / "samples/index.json", [
            p.relative_to(self.root).as_posix() for p in sorted((self.root / "samples").glob("*.json"))
        ])
        dump(self.root / "observation.json", self.obs)
        (self.root / "queries.sql").write_text("\n\n".join(
            f"-- {label}\n{sql.rstrip()}" for label, sql in self.sql.items()
        ) + "\n")
        (self.root / "README.md").write_text(render(self.obs))
        paths = validator.inventory(self.root)
        try:
            validator.scan(paths, secrets)
            self.manifest["files"] = {name: sha256(path) for name, path in paths.items()}
            manifest_path = self.root / "manifest.json"
            dump(manifest_path, self.manifest)
            validator.scan({"manifest.json": manifest_path}, secrets)
        except ValueError:
            shutil.rmtree(self.root)
            raise
        validator.validate(self.root, secrets)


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

    lines = ["# ClickHouse destination evidence", "", f"Run result **{obs['result']}**.", ""]
    if "scope" in obs:
        lines += ["The test made the generation live through a fixture selector because the product "
                  "has no promotion controller yet.", ""]
    lines += ["Both controls are synthetic test fixtures. Estuary was outside this experiment. "
              "C-full models an upstream fill. C-naive models the obvious way of writing a patch as "
              "a replacement row. S1 is a stale-read diagnostic.", ""]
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
    if w.get("scale_reason"):
        lines += [w["scale_reason"], ""]
    t = obs["timings"]
    if "bootstrap_s" in t:
        lines += [f"Bootstrap reached a complete anchor in {t['bootstrap_s']} seconds.", ""]
    if "baseline_delivery_s" in t:
        lines += [f"Baseline delivery took {t['baseline_delivery_s']} seconds after that anchor.", ""]
    if "capture_s" in t:
        lines += [f"The last mutation reached durable capture {t['capture_s']} seconds after the first "
                  f"mutation submission. The destination checkpoint reached it after {t['catch_up_s']} "
                  f"seconds. The fixture waited for each checkpoint before submitting the next transaction.", ""]
    if "capture_wait_s" in t:
        lines += [f"Waiting for PostgreSQL commits took {t['source_commit_wait_s']} seconds in total. "
                  f"Waiting for durable capture took {t['capture_wait_s']} seconds after those commits. "
                  f"Waiting for ClickHouse delivery took another {t['delivery_wait_s']} seconds.", ""]
    if "s3_full_scan_s" in t:
        lines += [f"The full S3 scan with Python decoding took {t['s3_full_scan_s']} seconds during preflight.", ""]
    if "unchanged_toast_cells" in obs:
        lines += [f"History contained {obs['unchanged_toast_cells']} unchanged-TOAST cells.", ""]
    if obs.get("moments"):
        lines += ["Correctness compares keyed rows with PostgreSQL. Wrong values count rows per key, "
                  "so duplicates can contribute. S0 reports raw canonical scan latency only.", ""]
        provider = obs.get("settings", {}).get("s3_sql_provider")
        if provider == "probe-sql":
            lines += ["S3 timing uses a fixture SQL projection of the canonical query. "
                      "Python decoding supplies an independent correctness check.", ""]
        elif provider == "generated":
            lines += ["S3 timing uses the generated typed view. Python decoding supplies an independent "
                      "correctness check.", ""]
        warm_runs = obs.get("settings", {}).get("warm_runs", 5)
        lines += [f"Timings record the first observed query and the median of {warm_runs} warm repeats in "
                  "randomized order when all repeats qualified. Each server query profile is keyed "
                  "by its log comment. Merge-time measurements require timestamped overlap on the "
                  "queried table. The fixture runs one query and one table merge at a time.", ""]
    if "target_projection" in obs:
        projection = obs["target_projection"]
        lines += [f"The target wall-time projection is {projection['wall_s']} seconds. It scales "
                  "phase rates from this probe and leaves the generated view and large-part readback "
                  "costs to the article-scale run.", ""]
    for table in validator.readme_tables(obs).values():
        lines.extend([*table, ""])
    if obs["result"] == "fail":
        failure = obs.get("failure", {})
        lines += [f"The run stopped at `{obs['stage']}` with `{failure.get('type', 'run failure')}`. "
                  "The failure detail is in observation.json.", ""]
    return "\n".join(lines).rstrip() + "\n"
