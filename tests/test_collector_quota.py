"""Regression tests: defer only the explicit Neon quota error."""
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

os.environ["DATABASE_URL"] = "sqlite://"

from sqlalchemy.exc import OperationalError
import collector


def db_error(message):
    return OperationalError(None, None, RuntimeError(message))


class CollectorQuotaTests(unittest.TestCase):
    def test_neon_quota_is_deferred_and_visible(self):
        with tempfile.TemporaryDirectory() as folder:
            summary = Path(folder) / "summary.md"
            with patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(summary)}), \
                 patch.object(collector, "main", side_effect=db_error(
                     "ERROR: Your account or project has exceeded the quota. "
                     "Upgrade your plan to increase limits."
                 )), \
                 patch.object(collector.engine, "dispose") as dispose, \
                 patch("builtins.print") as log:
                collector.run()
            self.assertIn("Collection deferred", summary.read_text(encoding="utf-8"))
            self.assertIn("retry automatically", summary.read_text(encoding="utf-8"))
            self.assertIn("::warning", log.call_args.args[0])
            dispose.assert_called_once()

    def test_other_database_errors_still_fail(self):
        for error in ("password authentication failed", "connection timed out",
                      "permission denied", "disk quota exceeded"):
            with self.subTest(error=error), \
                 patch.object(collector, "main", side_effect=db_error(error)), \
                 patch.object(collector.engine, "dispose") as dispose:
                with self.assertRaises(OperationalError):
                    collector.run()
                dispose.assert_called_once()

    def test_successful_collection_is_untouched(self):
        with patch.object(collector, "main") as main, \
             patch.object(collector.engine, "dispose") as dispose:
            collector.run()
            main.assert_called_once()
            dispose.assert_called_once()

    def test_unexpected_bug_still_fails(self):
        with patch.object(collector, "main", side_effect=ValueError("bug")), \
             patch.object(collector.engine, "dispose"):
            with self.assertRaises(ValueError):
                collector.run()


if __name__ == "__main__":
    unittest.main()
