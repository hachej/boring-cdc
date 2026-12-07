"""Regression tests for the recorded target packet, without running a benchmark."""

import hashlib
import json
import shutil
import tempfile
import unittest
from pathlib import Path

from article4_packet import render, validate


TARGET = Path(__file__).resolve().parents[2] / "evidence/article4/target"


class PacketValidation(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.packet = Path(temporary.name) / "target"
        shutil.copytree(TARGET, self.packet)

    def reseal(self, name, content):
        path = self.packet / name
        path.write_text(content)
        manifest = self.packet / "manifest.json"
        data = json.loads(manifest.read_text())
        data["files"][name] = hashlib.sha256(path.read_bytes()).hexdigest()
        manifest.write_text(json.dumps(data))

    def test_removing_each_required_naive_scan_fails(self):
        validate(self.packet)
        original = (TARGET / "observation.json").read_text()
        for moment in ("M1", "M3"):
            for repeat in range(6):
                query_id = f"article4-timed-{moment}-S2n-scan-{repeat}"
                with self.subTest(query_id=query_id):
                    obs = json.loads(original)
                    del obs["timed_query_results"][query_id]
                    self.reseal("observation.json", json.dumps(obs))
                    with self.assertRaisesRegex(ValueError, "missing stable S2n scan"):
                        validate(self.packet)

    def test_removing_the_observed_merge_scan_fails(self):
        obs = json.loads((TARGET / "observation.json").read_text())
        query_id, = obs["timings"]["queries"]["M2"]["S2n"]["scan"]["query_ids"]
        del obs["timed_query_results"][query_id]
        self.reseal("observation.json", json.dumps(obs))
        with self.assertRaisesRegex(ValueError, "missing observed M2 S2n scan"):
            validate(self.packet)

    def test_changed_naive_digest_fails(self):
        obs = json.loads((TARGET / "observation.json").read_text())
        record = obs["timed_query_results"]["article4-timed-M3-S2n-scan-0"]
        record["correctness"]["wrong_items_keys_sha256"] = "0" * 64
        self.reseal("observation.json", json.dumps(obs))
        with self.assertRaisesRegex(ValueError, "wrong-key digest"):
            validate(self.packet)

    def test_gate_mode_cannot_bypass_predicted_match_proof(self):
        obs = json.loads((TARGET / "observation.json").read_text())
        obs["mode"] = "gate"
        for moment in ("M1", "M3"):
            for repeat in range(6):
                del obs["timed_query_results"][f"article4-timed-{moment}-S2n-scan-{repeat}"]
        self.reseal("observation.json", json.dumps(obs))
        with self.assertRaisesRegex(ValueError, "missing stable S2n scan"):
            validate(self.packet)
        with self.assertRaisesRegex(ValueError, "missing stable S2n scan"):
            render(obs)

    def test_truthy_non_boolean_cannot_bypass_merge_digest_check(self):
        obs = json.loads((TARGET / "observation.json").read_text())
        query_id, = obs["timings"]["queries"]["M2"]["S2n"]["scan"]["query_ids"]
        record = obs["timed_query_results"][query_id]
        record["verified"] = 1
        record["correctness"]["wrong_items_keys_sha256"] = "0" * 64
        self.reseal("observation.json", json.dumps(obs))
        with self.assertRaisesRegex(ValueError, "incomplete timed query attribution"):
            validate(self.packet)

    def test_missing_warm_runs_cannot_use_constant_in_readme(self):
        obs = json.loads((TARGET / "observation.json").read_text())
        del obs["settings"]["warm_runs"]
        self.reseal("observation.json", json.dumps(obs))
        with self.assertRaisesRegex(ValueError, "settings.warm_runs"):
            validate(self.packet)

    def test_readme_line_endings_must_match_render_bytes(self):
        path = self.packet / "README.md"
        self.reseal(path.name, path.read_text().replace("\n", "\r\n"))
        with self.assertRaisesRegex(ValueError, "README prose"):
            validate(self.packet)

    def test_substituting_a_different_recorded_phase_time_fails(self):
        obs = json.loads((TARGET / "observation.json").read_text())
        timings = obs["timings"]
        readme = (TARGET / "README.md").read_text()
        measured = f"Waiting for ClickHouse delivery took another {timings['delivery_wait_s']} seconds."
        swapped = f"Waiting for ClickHouse delivery took another {timings['capture_wait_s']} seconds."
        self.assertIn(measured, readme)
        self.reseal("README.md", readme.replace(measured, swapped, 1))
        with self.assertRaisesRegex(ValueError, "README prose"):
            validate(self.packet)

    def test_substituting_another_styles_point_lookup_reads_fails(self):
        readme = (TARGET / "README.md").read_text()
        obs = json.loads((TARGET / "observation.json").read_text())
        records = obs["timed_query_results"]
        s3 = records["article4-timed-M3-S3-A3-0"]["query_log"]["read_rows"]
        s2 = records["article4-timed-M3-S2-A3-0"]["query_log"]["read_rows"]
        measured = f"| S3 | {s3} | {s3} | {s3} |"
        swapped = f"| S3 | {s2} | {s2} | {s2} |"
        self.assertIn(measured, readme)
        self.reseal("README.md", readme.replace(measured, swapped, 1))
        with self.assertRaisesRegex(ValueError, "README table cells"):
            validate(self.packet)


if __name__ == "__main__":
    unittest.main()
