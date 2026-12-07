"""Exercise the warm-up failure path with a mocked ClickHouse fixture."""

import contextlib
import io
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import article4_benchmark as benchmark


class WarmupFailures(unittest.TestCase):
    def test_resource_failure_unqualifies_only_affected_source_and_phase(self):
        for exception_code in (241, 159, None):
            with self.subTest(exception_code=exception_code):
                self.check_failed_warmup(exception_code)

    def check_failed_warmup(self, exception_code):
        fixture = Mock()
        fixture.redact.side_effect = lambda text: text
        fixture.rows.return_value = []
        fixture.iter_rows.return_value = []
        packet = SimpleNamespace(obs={"timings": {}}, sql={})
        target = "article4-warmup-M1-S3-scan"
        executed = []

        @contextlib.contextmanager
        def respond(sql, *, query_id, **kwargs):
            executed.append(query_id)
            if query_id == target:
                if exception_code is None:
                    raise TimeoutError("mock client timeout")
                yield io.BytesIO(f"Code: {exception_code}. Mock server resource failure\n".encode())
                return
            yield io.BytesIO(b'{"id":1}\n')

        def attempt(fixture, scope, task, sql, record, *args):
            executed.append(record["query_id"])
            record.update(verified=True, elapsed_s=1.0, correctness={"rows": 1}, analyst_result=[])

        def profiles(fixture, packet, records):
            self.assertTrue(target in records, "failed warm-up was not sent to query_log collection")
            for record in records.values():
                record["query_log"] = {"read_rows": 1, "memory_usage": 2}

        fixture.ch_response.side_effect = respond
        tasks = {(style, name): f"{name} {style}" for style in ("S2", "S2n", "S3") for name in ("scan", "A3")}
        with patch.object(benchmark, "attempt", side_effect=attempt), \
             patch.object(benchmark, "oracle_analyst", return_value={}), \
             patch.object(benchmark, "scan_state", return_value=({"state_sha256": "ref"}, None, {"A3": []}, None)), \
             patch.object(benchmark, "storage"), \
             patch.object(benchmark, "collect_profiles", side_effect=profiles), \
             contextlib.redirect_stdout(io.StringIO()):
            benchmark.measure(fixture, packet, {}, tasks, {}, set(), set(), None)

        self.assertIn("article4-timed-M1-S3-scan-0", executed)
        self.assertIn("article4-timed-M1-S2-scan-5", executed)
        timing = packet.obs["timings"]["queries"]
        for name in ("scan", "A3"):
            unqualified = timing["M1"]["S3"][name]
            self.assertIsNone(unqualified["warm_median_s"])
            self.assertIs(unqualified["warmup_qualified"], False)
            self.assertEqual(unqualified["first_observed_s"], 1.0)
            self.assertEqual(len(unqualified["warm_samples_s"]), benchmark.WARM_RUNS)
        self.assertEqual(timing["M1"]["S2"]["scan"]["warm_median_s"], 1.0)
        self.assertEqual(timing["M1"]["S2n"]["scan"]["warm_median_s"], 1.0)
        self.assertEqual(timing["M3"]["S3"]["scan"]["warm_median_s"], 1.0)
        failure = packet.obs["warmup_failures"][target]
        self.assertIs(failure["verified"], False)
        self.assertIs(failure["failure"]["resource_limit"], True)
        self.assertEqual(failure["query_log"]["read_rows"], 1)
        if exception_code is None:
            fixture.ch.assert_any_call(f"KILL QUERY WHERE query_id='{target}' SYNC")


if __name__ == "__main__":
    unittest.main()
