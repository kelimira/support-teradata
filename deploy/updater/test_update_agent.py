import contextlib
import importlib.util
import io
import json
import os
import pathlib
import tempfile
import unittest
import urllib.error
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
        with patch.object(updater, "report", side_effect=lambda job, status, *args: phases.append(status)), patch.object(updater, "resolve_latest", return_value=("v1", "repo@sha256:digest", "via registry")), patch.object(updater, "restart_ecs") as restart:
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
        with patch.object(updater, "report", side_effect=RuntimeError("claimed")), patch.object(updater, "resolve_latest") as pull:
            updater.update({"request_id": "id", "current_version": "v1"}, "ecs")
            pull.assert_not_called()

REGISTRY = "registry.devops.elastio.us"
PASSWORD = "bsar_s3cret-never-logged"
PRIVATE = REGISTRY + "/development/elastio-database-monitoring-agent"
PUBLIC = "public.ecr.aws/elastio-development/elastio-database-monitoring-agent"
DIGEST = "sha256:" + "ab" * 32
CREDENTIAL = {
    "registry": REGISTRY, "username": "dbagent", "password": PASSWORD,
    "expires_at": "2026-10-02T13:00:00Z",
    "images": {"agent": PRIVATE, "ed": REGISTRY + "/development/elastio-database-monitoring-ed"},
    "fallback": {"agent": PUBLIC, "ed": "public.ecr.aws/elastio-development/elastio-database-monitoring-ed"},
}


class Fleet:
    """A fake Elastio, Docker and cosign that record everything the updater does."""

    def __init__(self, credential=CREDENTIAL, login_fails=False, verify_fails=(), version="2.0.0"):
        self.credential = credential
        self.login_fails = login_fails
        self.verify_fails = verify_fails
        self.version = version
        self.calls = []
        self.reports = []
        self.configs = []

    def api(self, path, body=None):
        if path == "/update/pull-credential":
            self.calls.append(("api", path, json.dumps(body)))
            if isinstance(self.credential, Exception):
                raise self.credential
            return self.credential
        if path == "/update/report":
            self.reports.append(body)
            return None
        raise AssertionError(path)

    def command(self, *args, env=None, stdin=None):
        self.calls.append(args)
        config = (env or {}).get("DOCKER_CONFIG")
        if args[:2] == ("docker", "login"):
            assert config and os.path.isdir(config), "login must use the throwaway DOCKER_CONFIG"
            assert stdin == PASSWORD and PASSWORD not in args
            self.configs.append(config)
            if self.login_fails:
                raise RuntimeError("docker operation failed; inspect deployment logs")
            return ""
        if args[:2] == ("docker", "pull"):
            if args[2].startswith(REGISTRY):
                assert config in self.configs, "a registry pull needs the login"
            return ""
        if args[:3] == ("docker", "image", "inspect"):
            repository = args[3].rsplit(":", 1)[0]
            return json.dumps([{"Config": {"Labels": {"org.opencontainers.image.version": self.version}}, "RepoDigests": [repository + "@" + DIGEST]}])
        if args[:2] == ("cosign", "verify"):
            if any(args[-1].startswith(prefix) for prefix in self.verify_fails):
                raise RuntimeError("cosign operation failed; inspect deployment logs")
            return "[]"
        raise AssertionError(args)

    @contextlib.contextmanager
    def run(self):
        key = tempfile.NamedTemporaryFile(suffix=".pub")
        output = io.StringIO()
        with key, patch.dict(os.environ, {"ELASTIO_DBMON_UPDATE_CHANNEL": "development", "ELASTIO_DBMON_UPDATE_PUBLIC_KEY": key.name}), \
                patch.object(updater, "api", side_effect=self.api), patch.object(updater, "command", side_effect=self.command), \
                contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
            self.output = output
            yield

    def deploy(self, deployment):
        restarts = {}
        with self.run(), patch.object(updater, "restart_" + deployment, side_effect=lambda image: restarts.setdefault("image", image)):
            updater.update({"request_id": "id", "current_version": "1.0.0"}, deployment)
        return restarts.get("image")

    def verified(self):
        return [call[-1] for call in self.calls if call[:2] == ("cosign", "verify")]

    def details(self):
        return [r["detail"] for r in self.reports]

    def assert_never_leaked(self, test):
        test.assertNotIn(PASSWORD, self.output.getvalue())
        test.assertNotIn(PASSWORD, json.dumps(self.reports))
        test.assertFalse(any(PASSWORD in json.dumps(call) for call in self.calls))
        for config in self.configs:
            test.assertFalse(os.path.exists(config), "throwaway DOCKER_CONFIG must be removed")


class RegistryPath(unittest.TestCase):
    def test_registry_happy_path_deploys_by_digest_from_the_registry(self):
        for deployment in ("docker", "vm"):
            with self.subTest(deployment=deployment):
                fleet = Fleet()
                self.assertEqual(fleet.deploy(deployment), PRIVATE + "@" + DIGEST)
                self.assertEqual([r["status"] for r in fleet.reports], ["checking", "downloading", "restarting", "verifying"])
                self.assertEqual(fleet.details()[-2:], ["via registry", "via registry"])
                self.assertEqual(fleet.verified(), [PRIVATE + "@" + DIGEST])
                self.assertFalse(any(PUBLIC in json.dumps(call) for call in fleet.calls), "the registry path must not touch ECR Public")
                fleet.assert_never_leaked(self)

    def test_ecs_writes_the_public_reference_at_the_registry_digest(self):
        fleet = Fleet()
        self.assertEqual(fleet.deploy("ecs"), PUBLIC + "@" + DIGEST)
        self.assertEqual(fleet.details()[-1], "via registry")
        # Decided and verified through the registry, then confirmed on ECR Public.
        self.assertEqual(fleet.verified(), [PRIVATE + "@" + DIGEST, PUBLIC + "@" + DIGEST])
        fleet.assert_never_leaked(self)

    def test_ecs_refuses_a_digest_missing_from_ecr_public(self):
        fleet = Fleet(verify_fails=(PUBLIC,))
        self.assertIsNone(fleet.deploy("ecs"))
        self.assertEqual(fleet.reports[-1]["status"], "failed")
        self.assertIn("not published and signed on ECR Public", fleet.reports[-1]["detail"])

    def test_each_failure_falls_back_to_ecr_public_and_names_the_step(self):
        unavailable = urllib.error.HTTPError("https://elastio/update/pull-credential", 503, "Service Unavailable", {},
                                             io.BytesIO(json.dumps({"error": "registry down", "fallback": CREDENTIAL["fallback"]}).encode()))
        cases = {
            "pull-credential (HTTP 503)": dict(credential=unavailable),
            "pull-credential (Elastio unreachable)": dict(credential=urllib.error.URLError("connection refused")),
            "registry login": dict(login_fails=True),
            "signature verification through the registry": dict(verify_fails=(REGISTRY,)),
            "pull-credential (unexpected image)": dict(credential=dict(CREDENTIAL, images={"agent": REGISTRY + "/production/elastio-database-monitoring-agent"})),
        }
        for step, fault in cases.items():
            for deployment in ("docker", "vm", "ecs"):
                with self.subTest(step=step, deployment=deployment):
                    fleet = Fleet(**fault)
                    self.assertEqual(fleet.deploy(deployment), PUBLIC + "@" + DIGEST)
                    self.assertEqual(fleet.details()[-1], f"via ECR Public (registry unavailable: {step})")
                    self.assertIn(f"Registry pull path unavailable ({step}); falling back to ECR Public", fleet.output.getvalue())
                    self.assertEqual(fleet.verified()[-1], PUBLIC + "@" + DIGEST)
                    fleet.assert_never_leaked(self)

    def test_fallback_that_also_fails_fails_the_job(self):
        fleet = Fleet(verify_fails=(REGISTRY, PUBLIC))
        self.assertIsNone(fleet.deploy("docker"))
        self.assertEqual(fleet.reports[-1]["status"], "failed")
        fleet.assert_never_leaked(self)

    def test_docker_config_is_removed_on_success_and_on_failure(self):
        for fault in (dict(), dict(login_fails=True), dict(verify_fails=(REGISTRY,))):
            with self.subTest(fault=fault):
                fleet = Fleet(**fault)
                fleet.deploy("docker")
                self.assertEqual(len(fleet.configs), 1)
                self.assertFalse(os.path.exists(fleet.configs[0]))

    def test_throwaway_config_names_the_registry_so_no_host_credential_store_is_used(self):
        seen = {}
        def command(*args, env=None, stdin=None):
            seen.update(json.loads((pathlib.Path(env["DOCKER_CONFIG"]) / "config.json").read_text()))
            return ""
        with patch.object(updater, "command", side_effect=command):
            with updater.registry_login(REGISTRY, "dbagent", PASSWORD):
                pass
        self.assertEqual(seen, {"auths": {REGISTRY: {}}})

    def test_password_goes_to_docker_on_stdin_only(self):
        fleet = Fleet()
        fleet.deploy("docker")
        login = [call for call in fleet.calls if call[:2] == ("docker", "login")]
        self.assertEqual(login, [("docker", "login", "--username", "dbagent", "--password-stdin", REGISTRY)])
        fleet.assert_never_leaked(self)

    def test_command_passes_stdin_and_never_echoes_output(self):
        with self.assertRaises(RuntimeError) as raised:
            updater.command("python3", "-c", "import sys; print(sys.stdin.read()); sys.exit(1)", stdin=PASSWORD)
        self.assertNotIn(PASSWORD, str(raised.exception))
        self.assertEqual(updater.command("python3", "-c", "import sys; print(sys.stdin.read(), end='')", stdin="x"), "x")


if __name__ == "__main__":
    unittest.main()
