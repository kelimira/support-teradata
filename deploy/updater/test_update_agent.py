import base64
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

    def __init__(self, credential=CREDENTIAL, login_fails=False, verify_fails=(), version="2.0.0", crane_fails=()):
        self.credential = credential
        self.login_fails = login_fails
        self.crane_fails = crane_fails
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
        if args[0] == "crane":
            # No daemon: the registry's auth must already be in the throwaway
            # config, written directly, because nothing logs in.
            reference = args[2]
            assert PASSWORD not in json.dumps(args), "the password never goes on a command line"
            if reference.startswith(REGISTRY):
                self.assert_written_auth(config)
            if any(reference.startswith(prefix) for prefix in self.crane_fails):
                raise RuntimeError("crane operation failed; inspect deployment logs")
            if args[1] == "digest":
                assert reference.endswith(":latest")
                return DIGEST + "\n"
            if args[1] == "config":
                assert reference.endswith("@" + DIGEST), "the version is read at the digest that is verified"
                return json.dumps({"architecture": "arm64", "config": {"Labels": {"org.opencontainers.image.version": self.version}}})
        if args[:2] == ("cosign", "verify"):
            if args[-1].startswith(REGISTRY) and config not in self.configs:
                self.assert_written_auth(config)
            if any(args[-1].startswith(prefix) for prefix in self.verify_fails):
                raise RuntimeError("cosign operation failed; inspect deployment logs")
            return "[]"
        raise AssertionError(args)

    def assert_written_auth(self, config):
        assert config and os.path.isdir(config), "a registry read needs the throwaway DOCKER_CONFIG"
        path = pathlib.Path(config) / "config.json"
        assert oct(path.stat().st_mode & 0o777) == oct(0o600), "the config holding the password is private"
        assert oct(pathlib.Path(config).stat().st_mode & 0o777) == oct(0o700)
        auth = base64.b64encode(f"dbagent:{PASSWORD}".encode()).decode()
        assert json.loads(path.read_text()) == {"auths": {REGISTRY: {"auth": auth}}}, "auth is written directly, nothing else"
        if config not in self.configs:
            self.configs.append(config)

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
        everywhere = ("docker", "vm", "ecs")
        cases = {
            "pull-credential (HTTP 503)": (dict(credential=unavailable), everywhere),
            "pull-credential (Elastio unreachable)": (dict(credential=urllib.error.URLError("connection refused")), everywhere),
            # Docker logs in; ECS has no daemon and nothing to log in to, so
            # a refused credential shows when crane first reads the registry.
            "registry login": (dict(login_fails=True), ("docker", "vm")),
            "registry resolve": (dict(crane_fails=(REGISTRY,)), ("ecs",)),
            "signature verification through the registry": (dict(verify_fails=(REGISTRY,)), everywhere),
            "pull-credential (unexpected image)": (dict(credential=dict(CREDENTIAL, images={"agent": REGISTRY + "/production/elastio-database-monitoring-agent"})), everywhere),
        }
        for step, (fault, deployments) in cases.items():
            for deployment in deployments:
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


class Daemonless(unittest.TestCase):
    """ECS: Fargate has no Docker daemon, so the updater must never need one."""

    def test_ecs_never_calls_docker(self):
        for fault in (dict(), dict(credential=urllib.error.URLError("down")), dict(crane_fails=(REGISTRY,)), dict(verify_fails=(REGISTRY,))):
            with self.subTest(fault=fault):
                fleet = Fleet(**fault)
                self.assertEqual(fleet.deploy("ecs"), PUBLIC + "@" + DIGEST)
                self.assertFalse([call for call in fleet.calls if call[0] == "docker"], "no daemon on Fargate")
                fleet.assert_never_leaked(self)

    def test_ecs_reads_through_the_registry_with_auth_written_directly(self):
        fleet = Fleet()
        self.assertEqual(fleet.deploy("ecs"), PUBLIC + "@" + DIGEST)
        crane = [call[:3] for call in fleet.calls if call[0] == "crane"]
        self.assertEqual(crane, [("crane", "digest", PRIVATE + ":latest"), ("crane", "config", PRIVATE + "@" + DIGEST)])
        self.assertEqual(len(fleet.configs), 1, "one throwaway config per update")
        fleet.assert_never_leaked(self)

    def test_ecs_fallback_reads_ecr_public_anonymously(self):
        fleet = Fleet(credential=urllib.error.URLError("down"))
        fleet.deploy("ecs")
        crane = [call[:3] for call in fleet.calls if call[0] == "crane"]
        self.assertEqual(crane, [("crane", "digest", PUBLIC + ":latest"), ("crane", "config", PUBLIC + "@" + DIGEST)])
        self.assertEqual(fleet.configs, [], "nothing to authenticate to ECR Public with")

    def test_an_image_without_a_version_label_is_refused(self):
        fleet = Fleet(version=None, credential=urllib.error.URLError("down"))
        self.assertIsNone(fleet.deploy("ecs"))
        self.assertEqual(fleet.reports[-1]["status"], "failed")

    def test_registry_config_is_private_and_removed(self):
        with updater.registry_config(REGISTRY, "dbagent", PASSWORD) as env:
            directory = pathlib.Path(env["DOCKER_CONFIG"])
            config = directory / "config.json"
            self.assertEqual(directory.stat().st_mode & 0o777, 0o700)
            self.assertEqual(config.stat().st_mode & 0o777, 0o600)
            auth = json.loads(config.read_text())["auths"][REGISTRY]["auth"]
            self.assertEqual(base64.b64decode(auth).decode(), "dbagent:" + PASSWORD)
        self.assertFalse(directory.exists())
        with self.assertRaises(ValueError):
            with updater.registry_config(REGISTRY, "dbagent", PASSWORD) as env:
                directory = pathlib.Path(env["DOCKER_CONFIG"])
                raise ValueError("update failed")
        self.assertFalse(directory.exists(), "removed on failure too")


class FakeECS:
    def __init__(self, containers=("elastio-dbmon-agent", "elastio-dbmon-ed"), services=1):
        self.calls = []
        self.containers = containers
        self.services = services

    def describe_services(self, cluster, services):
        self.calls.append(("describe_services", cluster, tuple(services)))
        arn = "arn:aws:ecs:us-east-1:111122223333:task-definition/orders-uat:7"
        return {"services": [{"serviceName": services[0], "taskDefinition": arn}] * self.services}

    def describe_task_definition(self, taskDefinition):
        self.calls.append(("describe_task_definition", taskDefinition))
        return {"taskDefinition": {
            "taskDefinitionArn": taskDefinition, "revision": 7, "status": "ACTIVE", "family": "orders-uat",
            "requiresAttributes": [], "compatibilities": ["FARGATE"], "registeredAt": "then", "registeredBy": "someone",
            "taskRoleArn": "arn:aws:iam::111122223333:role/agent-task", "executionRoleArn": "arn:aws:iam::111122223333:role/agent-exec",
            "cpu": "512", "memory": "1024", "networkMode": "awsvpc",
            "containerDefinitions": [
                {"name": name, "image": "public.ecr.aws/elastio/" + name + ":old",
                 "secrets": [{"name": "ELASTIO_DBMON_API_KEY", "valueFrom": "arn:aws:secretsmanager:us-east-1:111122223333:secret:key"}]}
                for name in self.containers],
        }}

    def register_task_definition(self, **task):
        self.calls.append(("register_task_definition", task))
        return {"taskDefinition": {"taskDefinitionArn": "arn:aws:ecs:us-east-1:111122223333:task-definition/orders-uat:8"}}

    def update_service(self, **kwargs):
        self.calls.append(("update_service", kwargs))


class ECSRestart(unittest.TestCase):
    ENV = {"ELASTIO_DBMON_ECS_CLUSTER": "orders-uat", "ELASTIO_DBMON_ECS_SERVICE": "orders-uat-agent", "ELASTIO_DBMON_ECS_CONTAINER": ""}

    def restart(self, ecs, image=PUBLIC + "@" + DIGEST):
        with patch.dict(os.environ, self.ENV), patch.object(updater, "ecs_client", return_value=ecs), \
                patch.object(updater, "command", side_effect=AssertionError("no CLI on the ECS path")):
            updater.restart_ecs(image)

    def test_only_the_agent_image_changes_and_the_full_arn_is_passed(self):
        ecs = FakeECS()
        self.restart(ecs)
        registered = [c[1] for c in ecs.calls if c[0] == "register_task_definition"]
        self.assertEqual(len(registered), 1)
        task = registered[0]
        for key in updater.TASK_DEFINITION_READ_ONLY:
            self.assertNotIn(key, task)
        images = {c["name"]: c["image"] for c in task["containerDefinitions"]}
        self.assertEqual(images, {"elastio-dbmon-agent": PUBLIC + "@" + DIGEST, "elastio-dbmon-ed": "public.ecr.aws/elastio/elastio-dbmon-ed:old"})
        self.assertEqual(task["taskRoleArn"], "arn:aws:iam::111122223333:role/agent-task")
        self.assertEqual(task["containerDefinitions"][0]["secrets"][0]["name"], "ELASTIO_DBMON_API_KEY")
        # The module's IAM condition matches family:revision, so the full ARN.
        self.assertEqual(ecs.calls[-1], ("update_service", {"cluster": "orders-uat", "service": "orders-uat-agent",
                                                             "taskDefinition": "arn:aws:ecs:us-east-1:111122223333:task-definition/orders-uat:8"}))

    def test_a_missing_container_or_service_changes_nothing(self):
        for ecs in (FakeECS(containers=("something-else",)), FakeECS(services=0)):
            with self.subTest(calls=ecs.containers):
                with self.assertRaises(RuntimeError):
                    self.restart(ecs)
                self.assertFalse([c for c in ecs.calls if c[0] in ("register_task_definition", "update_service")])


class Configuration(unittest.TestCase):
    def test_an_empty_agent_id_is_unset_and_nothing_is_asked(self):
        for value in ("", "   "):
            with self.subTest(value=repr(value)):
                output = io.StringIO()
                asked = []
                with patch.dict(os.environ, {"ELASTIO_DBMON_DEPLOYMENT": "ecs", "ELASTIO_DBMON_AGENT_ID": value}), \
                        patch.object(updater.urllib.request, "urlopen", side_effect=lambda *a, **k: asked.append(a)), \
                        patch.object(updater.time, "sleep", side_effect=KeyboardInterrupt), contextlib.redirect_stdout(output):
                    with self.assertRaises(KeyboardInterrupt):
                        updater.main()
                self.assertEqual(asked, [], "no request may name an empty agent")
                self.assertIn("ELASTIO_DBMON_AGENT_ID is empty", output.getvalue())

    def test_a_configured_agent_id_reaches_elastio(self):
        with patch.dict(os.environ, {"ELASTIO_DBMON_AGENT_ID": " f47c5278 ", "ELASTIO_DBMON_SERVER_URL": "https://elastio/agent/", "ELASTIO_DBMON_API_KEY": "t"}):
            seen = []
            def urlopen(request, timeout):
                seen.append(request.full_url)
                raise urllib.error.URLError("stop")
            with patch.object(updater.urllib.request, "urlopen", side_effect=urlopen):
                with self.assertRaises(urllib.error.URLError):
                    updater.api("/update/work")
        self.assertEqual(seen, ["https://elastio/agent/agents/f47c5278/update/work"])

    def test_every_request_names_the_updater_not_python_urllib(self):
        # Cloudflare refuses "Python-urllib/3.x" with 403, error 1010 (#24).
        with patch.dict(os.environ, {"ELASTIO_DBMON_AGENT_ID": "a", "ELASTIO_DBMON_SERVER_URL": "https://elastio/agent", "ELASTIO_DBMON_API_KEY": "t"}):
            seen = []
            def urlopen(request, timeout):
                seen.append({k.lower(): v for k, v in request.header_items()})
                raise urllib.error.URLError("stop")
            with patch.object(updater.urllib.request, "urlopen", side_effect=urlopen):
                for body in (None, {"x": 1}):
                    with self.assertRaises(urllib.error.URLError):
                        updater.api("/update/work", body)
        self.assertEqual(len(seen), 2)
        for headers in seen:
            self.assertEqual(headers.get("user-agent"), "elastio-dbmon-updater/1")
            self.assertNotIn("python-urllib", headers.get("user-agent", "").lower())

    def test_a_failed_poll_says_what_failed_and_nothing_secret(self):
        cases = [
            (urllib.error.HTTPError("https://elastio/agent/agents/a/update/work?deployment=ecs", 403, "Forbidden", {}, None), "Elastio answered HTTP 403"),
            (urllib.error.URLError(TimeoutError("timed out")), "cannot reach Elastio (TimeoutError)"),
            (RuntimeError("docker operation failed; inspect deployment logs"), "update failed (RuntimeError)"),
        ]
        for error, expected in cases:
            with self.subTest(expected=expected):
                output = io.StringIO()
                with patch.dict(os.environ, {"ELASTIO_DBMON_DEPLOYMENT": "ecs", "ELASTIO_DBMON_AGENT_ID": "a", "ELASTIO_DBMON_API_KEY": "secret-token"}), \
                        patch.object(updater, "api", side_effect=error), \
                        patch.object(updater.time, "sleep", side_effect=KeyboardInterrupt), contextlib.redirect_stdout(output):
                    with self.assertRaises(KeyboardInterrupt):
                        updater.main()
                said = output.getvalue()
                self.assertIn(expected, said)
                for secret in ("secret-token", "deployment=ecs", "https://"):
                    self.assertNotIn(secret, said)

    def test_the_signing_key_defaults_to_the_one_baked_for_the_channel(self):
        with tempfile.TemporaryDirectory() as keys:
            for name in ("cosign-production.pub", "cosign-development.pub"):
                (pathlib.Path(keys) / name).write_text(name)
            with patch.object(updater, "BAKED_KEYS", pathlib.Path(keys)):
                for channel in ("production", "development"):
                    with patch.dict(os.environ, {"ELASTIO_DBMON_UPDATE_CHANNEL": channel, "ELASTIO_DBMON_UPDATE_PUBLIC_KEY": ""}):
                        self.assertEqual(updater.signing_key().name, f"cosign-{channel}.pub")
                override = pathlib.Path(keys) / "mine.pub"
                override.write_text("x")
                with patch.dict(os.environ, {"ELASTIO_DBMON_UPDATE_PUBLIC_KEY": str(override)}):
                    self.assertEqual(updater.signing_key(), override)
            with patch.object(updater, "BAKED_KEYS", pathlib.Path(keys) / "absent"), \
                    patch.dict(os.environ, {"ELASTIO_DBMON_UPDATE_CHANNEL": "production", "ELASTIO_DBMON_UPDATE_PUBLIC_KEY": ""}):
                with self.assertRaises(RuntimeError):
                    updater.signing_key()


if __name__ == "__main__":
    unittest.main()
