import os
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch
from scripts.neon_quota_watch import evaluate, emit, main

UTC = timezone.utc

class NeonQuotaWatchTests(unittest.TestCase):
    def project(self, compute_pct=10, transfer_pct=10, **kwargs):
        return {
            "consumption_period_start": "2027-01-01T00:00:00Z",
            "consumption_period_end": "2027-02-01T00:00:00Z",
            "compute_time_seconds": compute_pct * 3600,
            "data_transfer_bytes": transfer_pct * 50_000_000,
            **kwargs,
        }

    def test_below_threshold(self):
        period, alerts = evaluate(self.project(), [{"logical_size": 100_000_000}], datetime(2027,1,12,tzinfo=UTC))
        self.assertEqual(period, "2027-01-01")
        self.assertEqual(alerts, [])

    def test_all_three_thresholds(self):
        _, alerts = evaluate(self.project(60, 80), [{"logical_size": 900_000_000}], datetime(2027,1,12,tzinfo=UTC))
        self.assertEqual(alerts, ["compute-60", "transfer-80", "storage-90"])

    def test_projection_and_continuous_storage(self):
        _, alerts = evaluate(self.project(30, 10), [{"logical_size": 300_000_000}], datetime(2027,1,6,tzinfo=UTC))
        self.assertEqual(alerts, ["compute-projected"])

    def test_missing_period_end_inferred_only_for_month_start(self):
        _, alerts = evaluate(self.project(30, 10, consumption_period_end=None), [{"logical_size": 0}], datetime(2027,1,6,tzinfo=UTC))
        self.assertEqual(alerts, ["compute-projected"])

    def test_custom_quota(self):
        p = self.project(45, settings={"quota":{"compute_time_seconds":180_000}})
        _, alerts = evaluate(p, [{"logical_size": 0}], datetime(2027,1,12,tzinfo=UTC))
        self.assertEqual(alerts, ["compute-90"])

    def test_missing_metric_fails_not_silent_zero(self):
        p = self.project()
        p.pop("data_transfer_bytes")
        with self.assertRaises(KeyError):
            evaluate(p, [{"logical_size": 0}], datetime(2027,1,12,tzinfo=UTC))

    def test_unconfigured_never_calls_api(self):
        with tempfile.TemporaryDirectory() as d, patch.dict(os.environ, {"NEON_API_KEY":"", "NEON_PROJECT_ID":"", "GITHUB_OUTPUT":str(Path(d)/"out")}, clear=True), patch("scripts.neon_quota_watch.get_json") as api:
            main()
            api.assert_not_called()
            self.assertIn("alert=none", (Path(d)/"out").read_text())

if __name__ == "__main__":
    unittest.main()
