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
NUMBER = re.compile(r"(?<![\w.])-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?(?![\w.]|,\d)")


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
    available = set(numbers(obs))
    prose = re.sub(r"(?<=\d),(?=\d{3}\b)", "", paths["README.md"].read_text())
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
