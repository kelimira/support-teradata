import importlib.util
import json
import os
import pathlib
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("updater", pathlib.Path(__file__).with_name("update-agent.py"))
updater = importlib.util.module_from_spec(spec)
spec.loader.exec_module(updater)

class Updates(unittest.TestCase):
    def test_latest_is_not_pinnable_by_request(self):
        with patch.dict(os.environ, {"ELASTIO_DBMON_UPDATE_CHANNEL": "development"}):
            self.assertTrue(updater.latest_image().endswith(":latest"))
        with patch.dict(os.environ, {"ELASTIO_DBMON_UPDATE_CHANNEL": "old-version"}):
            with self.assertRaises(RuntimeError):
                updater.latest_image()

    def test_noop_does_not_restart_or_claim_rollout_completed(self):
        phases = []
        with patch.object(updater, "report", side_effect=lambda job, status, *args: phases.append(status)), patch.object(updater, "pull_latest", return_value=("v1", "repo@sha256:digest")), patch.object(updater, "restart_ecs") as restart:
            updater.update({"request_id": "id", "current_version": "v1"}, "ecs")
            restart.assert_not_called()
        self.assertEqual(phases, ["checking", "downloading", "idle"])

    def test_compose_must_accept_immutable_image_before_restart(self):
        calls = []
        def command(*args, **kwargs):
            calls.append(args)
            return json.dumps({"services": {"agent": {"image": "old:pinned"}}})
        with patch.dict(os.environ, {"ELASTIO_DBMON_COMPOSE_FILE": "compose.yml"}), patch.object(updater, "command", side_effect=command):
            with self.assertRaises(RuntimeError):
                updater.restart_docker("repo@sha256:latest")
        self.assertFalse(any("up" in call for call in calls))

    def test_failed_claim_cannot_restart_or_overwrite_another_job(self):
        with patch.object(updater, "report", side_effect=RuntimeError("claimed")), patch.object(updater, "pull_latest") as pull:
            updater.update({"request_id": "id", "current_version": "v1"}, "ecs")
            pull.assert_not_called()

if __name__ == "__main__":
    unittest.main()
