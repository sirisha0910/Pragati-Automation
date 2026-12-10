import contextlib
import io
import unittest
from unittest.mock import patch

from orchestration import silver_pipeline
from datetime import datetime


class SilverPipelineCliTests(unittest.TestCase):
    @patch("orchestration.silver_pipeline.run", return_value={"layer": "SILVER", "status": "SUCCESS"})
    @patch("orchestration.silver_pipeline.profile")
    def test_no_arguments_runs_silver(self, profile, run):
        with contextlib.redirect_stdout(io.StringIO()):
            status = silver_pipeline.main([])
        self.assertEqual(status, 0)
        run.assert_called_once()
        profile.assert_not_called()

    @patch("orchestration.silver_pipeline.run")
    @patch("orchestration.silver_pipeline.profile", return_value={"layer": "SILVER", "status": "READY"})
    def test_dry_run_stays_read_only(self, profile, run):
        with contextlib.redirect_stdout(io.StringIO()):
            status = silver_pipeline.main(["--dry-run"])
        self.assertEqual(status, 0)
        profile.assert_called_once()
        run.assert_not_called()

class SilverCheckpointTests(unittest.TestCase):
    @staticmethod
    def manifest(batch_id):
        entry = {"source_batch_id": batch_id, "source_file_name": "feed.csv",
                 "file_hash": batch_id, "manifest_digest": batch_id, "source_row_count": 1}
        row = {"source_occurrence_id": batch_id, "raw_hash": batch_id,
               "raw_payload": [batch_id], "source_load_timestamp": datetime(2025, 1, 1)}
        return entry, [row]

    def test_incremental_selects_unseen_manifest_at_same_timestamp(self):
        first = self.manifest("previous")
        second = self.manifest("late")
        checkpoint = {silver_pipeline._manifest_key(first[0]): first[0]}
        pending = silver_pipeline._pending_manifests([first[0], second[0]], checkpoint, None, False)
        self.assertEqual(pending, [second[0]])

    def test_scoped_replay_does_not_reprocess_unrelated_manifest(self):
        first = self.manifest("previous")
        second = self.manifest("selected")
        checkpoint = {silver_pipeline._manifest_key(entry): entry for entry, _ in (first, second)}
        pending = silver_pipeline._pending_manifests([first[0], second[0]], checkpoint, "selected", True)
        self.assertEqual(pending, [second[0]])



if __name__ == "__main__":
    unittest.main()
