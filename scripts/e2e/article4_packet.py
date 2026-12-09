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
        observation_path = self.root / "observation.json"
        dump(observation_path, self.obs)
        (self.root / "queries.sql").write_text("\n\n".join(
            f"-- {label}\n{sql.rstrip()}" for label, sql in self.sql.items()
        ) + "\n")
        readme = validator.render(validator.read_observation(observation_path))
        (self.root / "README.md").write_bytes(readme.encode("utf-8"))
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
