"""Run the independent capture-only schema cases and seal their observations."""

import argparse
import datetime as dt
import json
import os
import platform
import secrets
import signal
import subprocess
import tempfile
import time
from pathlib import Path

from article4_fixture import CODES, CONFIG, PG_IMAGE, PREREQUISITES, seconds
from article4_packet import Packet


ACCEPTANCE = "scripts/acceptance/schema_change_live.sh"
OPERATOR_STEP = (
    "Stop capture and retain the old source and journal. Confirm a reseed into a new empty "
    "PostgreSQL database with the configured table definition, a new empty state directory and a new slot."
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--packet", type=Path)
    args = parser.parse_args()
    seed_rows = int(os.getenv("BCDC_ARTICLE4_SCHEMA_ROWS", "10000"))
    if not 0 <= seed_rows <= 50000:
        parser.error("schema seed must be between zero and fifty thousand rows")
    run_id = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ") + f"-schema-{os.getpid()}"
    path = (args.packet or Path("evidence/article4") / run_id).resolve()
    os.umask(0o077)
    packet = Packet(path, "schema", [
        "TMPDIR=/var/tmp BCDC_ARTICLE4_SCHEMA_ROWS=<rows> scripts/e2e/article4_schema.sh --packet <path>",
        f"M2_SCHEMA_SEED_ROWS=<rows> M2_SCHEMA_SAFE_STOP_OUT=<path> M2_SCHEMA_CASE_OUT=<path> {ACCEPTANCE}",
        "boring-cdc status --json",
    ], [ACCEPTANCE, CONFIG, PREREQUISITES, "compose.yaml", "scripts/e2e/article4_schema.sh",
        "scripts/e2e/article4_schema.py", "scripts/e2e/article4_packet.py", "scripts/validate/article4_packet.py"])
    packet.obs["workload"] = {"seed_rows_per_case": seed_rows, "seed_batch_rows": 500,
                              "destination": "unused ClickHouse endpoint"}
    packet.obs["stage"] = "schema_capture"
    packet.sql.update({
        "Nullable-column case (fresh capture state)": "ALTER TABLE public.orders ADD COLUMN note text NULL;",
        "Incompatible-type case (fresh capture state)": "ALTER TABLE public.orders ALTER COLUMN total TYPE text USING total::text;",
    })
    packet.manifest["tools"] = {"python": platform.python_version(),
                                "cargo": subprocess.check_output(["cargo", "--version"], text=True).strip()}
    with tempfile.TemporaryDirectory(prefix="article4-schema-", dir="/var/tmp") as tmp:
        work = Path(tmp)
        passwords = [secrets.token_hex(24) for _ in range(5)]
        credential_file = work / "credentials"
        credential_file.write_text("\n".join(passwords) + "\n")
        env = {**os.environ, "M2_SCHEMA_SEED_ROWS": str(seed_rows),
               "M2_SCHEMA_SAFE_STOP_OUT": str(work / "safe-stop"),
               "M2_SCHEMA_CASE_OUT": str(work / "cases"),
               "M2_SCHEMA_CREDENTIALS_FILE": str(credential_file)}
        clock = time.monotonic()
        rc = 1
        with (work / "acceptance.log").open("w") as log:
            child = subprocess.Popen([ACCEPTANCE], env=env, stdout=log, stderr=subprocess.STDOUT,
                                     start_new_session=True)

            def stop(signum, _frame):
                if child.poll() is None:
                    os.killpg(child.pid, signal.SIGTERM)
                raise InterruptedError(f"received signal {signum}")

            signal.signal(signal.SIGTERM, stop)
            try:
                rc = child.wait(timeout=1800)
            except (InterruptedError, KeyboardInterrupt, subprocess.TimeoutExpired) as error:
                if child.poll() is None:
                    os.killpg(child.pid, signal.SIGTERM)
                    child.wait(timeout=30)
                packet.obs["failure"] = {"type": type(error).__name__}
        packet.obs["timings"]["case_suite_s"] = seconds(time.monotonic() - clock)
        packet.obs["acceptance_exit_code"] = rc
        log_text = (work / "acceptance.log").read_text(errors="replace")
        packet.obs["diagnostic_codes"] = sorted(set(CODES.findall(log_text)))
        packet.obs["cases"] = cases = {}
        for case in ("nullable", "incompatible"):
            outcome = work / "cases" / f"{case}-result.json"
            status = work / "cases" / f"{case}-status.json"
            stable = work / "cases" / f"{case}-safe-stop.json"
            if outcome.exists():
                result = json.loads(outcome.read_text())
                packet.manifest["tools"]["postgresql"] = result["postgres_version"]
                cases[case] = {"capture_behavior": "stopped", "code": result["named_error"],
                               "operator_step": OPERATOR_STEP, "journal_proof": result}
                if status.exists():
                    try:
                        cases[case]["status"] = json.loads(status.read_text())
                    except json.JSONDecodeError:
                        cases[case]["status"] = {"error": "invalid status artifact"}
                if stable.exists():
                    cases[case]["later_commit_proof"] = json.loads(stable.read_text())
        packet.manifest["images"]["postgresql"] = {"pinned_reference": PG_IMAGE}
        image = subprocess.run(["docker", "image", "inspect", "-f", "{{.Id}}", PG_IMAGE],
                               text=True, capture_output=True)
        if image.returncode == 0:
            packet.manifest["images"]["postgresql"]["local_image_id"] = image.stdout.strip()
        packet.obs["gates"]["two_independent_capture_stops"] = len(cases) == 2 and all(
            "status" in case and "later_commit_proof" in case
            and case["code"] == "M2_RELATION_SCHEMA_CHANGE_UNSUPPORTED"
            and case["journal_proof"]["rejected_key_absent_from_journal"]
            and case["journal_proof"]["feedback_bounded"]
            and case["later_commit_proof"]["failure_armed"]
            and case["later_commit_proof"]["process_alive_after_later_commit"]
            for case in cases.values()
        )
        packet.obs["status_observed_in_both_cases"] = len(cases) == 2 and all(
            case.get("status", {}).get("exit_code") == 0
            and any(failure["retry_armed"] for failure in case["status"]["capture_failures"])
            for case in cases.values()
        )
        passed = rc == 0 and all(packet.obs["gates"].values())
        packet.obs.update(exit_code=0 if passed else 1, result="pass" if passed else "fail")
        if passed:
            packet.obs["stage"] = "complete"
        else:
            tail = log_text.splitlines()[-12:]
            for line in tail:
                for password in passwords:
                    line = line.replace(password, "<redacted>")
                if not any(fragment in line for fragment in ("://", "password=", "token=")):
                    print(line)
        packet.seal(passwords)
    print(f"Article 4 schema {packet.obs['result']}. Packet {path}")
    return packet.obs["exit_code"]


if __name__ == "__main__":
    raise SystemExit(main())
