#!/usr/bin/env python3
"""Deployment updater: polls Elastio for latest-only upgrades. Run outside the agent."""
import contextlib
import json
import os
import pathlib
import shutil
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

AGENT_IMAGE = "elastio-database-monitoring-agent"


def command(*args, env=None, stdin=None):
    # Deployment commands may contain credentials in their output: never echo it.
    # A secret goes in on stdin, never in args, which any local user can read in ps.
    result = subprocess.run(args, capture_output=True, text=True, env=env, input=stdin, timeout=600)
    if result.returncode:
        raise RuntimeError(f"{args[0]} operation failed; inspect deployment logs")
    return result.stdout


def api(path, body=None):
    url = os.environ["ELASTIO_DBMON_SERVER_URL"].rstrip("/") + "/agents/" + os.environ["ELASTIO_DBMON_AGENT_ID"] + path
    headers = {"Authorization": "Bearer " + os.environ["ELASTIO_DBMON_API_KEY"], "X-Quell-Agent": "deployment-updater/1", "Content-Type": "application/json"}
    request = urllib.request.Request(url, data=json.dumps(body).encode() if body is not None else None, headers=headers)
    with urllib.request.urlopen(request, timeout=30) as reply:
        raw = reply.read()
        return json.loads(raw) if raw else None


def report(job, status, version="", detail=""):
    return api("/update/report", {"request_id": job["request_id"], "status": status, "target_version": version, "detail": detail})


def channel():
    value = os.environ.get("ELASTIO_DBMON_UPDATE_CHANNEL", "production")
    if value not in ("production", "development"):
        raise RuntimeError("update channel must be production or development")
    return value


def public_repository():
    # Derived locally, never taken from a reply: the fallback has to work when
    # Elastio cannot be asked anything at all.
    registry = "elastio" if channel() == "production" else "elastio-development"
    return "public.ecr.aws/" + registry + "/" + AGENT_IMAGE


def latest_image():
    return public_repository() + ":latest"


def signing_key():
    key = pathlib.Path(os.environ["ELASTIO_DBMON_UPDATE_PUBLIC_KEY"])
    if not key.is_file():
        raise RuntimeError("configure the trusted Elastio image signing public key")
    return key


def verify(reference, env=None):
    command("cosign", "verify", "--key", str(signing_key()), reference, env=env)


def resolve(repository, env=None):
    """Pull repository:latest, return (version, repository@digest), verified."""
    image = repository + ":latest"
    command("docker", "pull", image, env=env)
    data = json.loads(command("docker", "image", "inspect", image, env=env))[0]
    version = (data["Config"].get("Labels") or {}).get("org.opencontainers.image.version")
    digest = next(d for d in data["RepoDigests"] if d.startswith(repository + "@sha256:"))
    if not version:
        raise RuntimeError("published image has no version label")
    verify(digest, env=env)
    return version, digest


class PathFailed(Exception):
    """The registry path failed at a named step; the updater falls back."""

    def __init__(self, step):
        super().__init__(step + " failed")
        self.step = step


def pull_credential():
    try:
        reply = api("/update/pull-credential", {"channel": channel()})
    except urllib.error.HTTPError as error:
        # 503 carries {"error", "fallback"}: Elastio has no credential to give.
        raise PathFailed(f"pull-credential (HTTP {error.code})") from None
    except Exception:
        raise PathFailed("pull-credential (Elastio unreachable)") from None
    try:
        registry = reply["registry"]
        username, password = reply["username"], reply["password"]
        image = reply["images"]["agent"]
    except (KeyError, TypeError):
        raise PathFailed("pull-credential (malformed reply)") from None
    # The reply names a registry, never an arbitrary image: a server that could
    # point the updater anywhere could serve an older signed agent.
    if not (registry and username and password) or image != f"{registry}/{channel()}/{AGENT_IMAGE}":
        raise PathFailed("pull-credential (unexpected image)")
    return registry, username, password, image


@contextlib.contextmanager
def registry_login(registry, username, password):
    """Docker and cosign environment logged in to the registry, in a throwaway DOCKER_CONFIG."""
    directory = tempfile.mkdtemp(prefix="elastio-dbmon-registry-")
    try:
        # A config that already holds an auth entry stops Docker detecting a
        # host credential store (pass, secretservice, osxkeychain), which would
        # keep the password after this directory is gone.
        (pathlib.Path(directory) / "config.json").write_text(json.dumps({"auths": {registry: {}}}))
        env = dict(os.environ, DOCKER_CONFIG=directory)
        try:
            command("docker", "login", "--username", username, "--password-stdin", registry, env=env, stdin=password)
        except Exception:
            raise PathFailed("registry login") from None
        yield env
    finally:
        shutil.rmtree(directory, ignore_errors=True)


def via_registry():
    registry, username, password, image = pull_credential()
    with registry_login(registry, username, password) as env:
        try:
            command("docker", "pull", image + ":latest", env=env)
        except Exception:
            raise PathFailed("registry pull") from None
        data = json.loads(command("docker", "image", "inspect", image + ":latest", env=env))[0]
        version = (data["Config"].get("Labels") or {}).get("org.opencontainers.image.version")
        digest = next((d for d in data["RepoDigests"] if d.startswith(image + "@sha256:")), None)
        if not version or not digest:
            raise PathFailed("registry resolve")
        try:
            verify(digest, env=env)
        except Exception:
            raise PathFailed("signature verification through the registry") from None
    return version, digest


def resolve_latest(deployment):
    """(version, image to deploy, path) -- registry first, ECR Public on any failure."""
    public = public_repository()
    try:
        version, digest = via_registry()
        path = "via registry"
    except Exception as error:
        step = error.step if isinstance(error, PathFailed) else "registry path"
        print(f"Registry pull path unavailable ({step}); falling back to ECR Public", flush=True)
        version, digest = resolve(public)
        return version, digest, f"via ECR Public (registry unavailable: {step})"
    if deployment != "ecs":
        # Pulled into the local image cache, so a restart never needs the registry.
        return version, digest, path
    # Fargate keeps no image cache and re-pulls on every task restart, so the
    # task definition must not depend on the registry being up, or holding a
    # credential that expires in an hour. The registry decided and verified
    # WHAT is deployed; ECS runs the same digest from ECR Public, which is
    # confirmed to exist and verify there first.
    reference = public + "@" + digest.split("@", 1)[1]
    try:
        verify(reference)
    except Exception:
        raise RuntimeError("the digest resolved through the registry is not published and signed on ECR Public") from None
    return version, reference, path


def restart_ecs(image):
    cluster = os.environ["ELASTIO_DBMON_ECS_CLUSTER"]
    service = os.environ["ELASTIO_DBMON_ECS_SERVICE"]
    name = os.environ.get("ELASTIO_DBMON_ECS_CONTAINER", "elastio-dbmon-agent")
    deployment = json.loads(command("aws", "ecs", "describe-services", "--cluster", cluster, "--services", service))["services"][0]
    task = json.loads(command("aws", "ecs", "describe-task-definition", "--task-definition", deployment["taskDefinition"]))["taskDefinition"]
    containers = [c for c in task["containerDefinitions"] if c["name"] == name]
    if len(containers) != 1:
        raise RuntimeError("configured ECS agent container was not found")
    containers[0]["image"] = image
    for key in ("taskDefinitionArn", "revision", "status", "requiresAttributes", "compatibilities", "registeredAt", "registeredBy", "deregisteredAt"):
        task.pop(key, None)
    # Private temporary file: task definitions may contain customer secrets.
    with tempfile.TemporaryDirectory() as directory:
        path = pathlib.Path(directory) / "task.json"
        path.write_text(json.dumps(task))
        path.chmod(0o600)
        arn = json.loads(command("aws", "ecs", "register-task-definition", "--cli-input-json", "file://" + str(path)))["taskDefinition"]["taskDefinitionArn"]
    command("aws", "ecs", "update-service", "--cluster", cluster, "--service", service, "--task-definition", arn)


def restart_docker(image):
    env = dict(os.environ, ELASTIO_DBMON_AGENT_IMAGE=image)
    compose = os.environ["ELASTIO_DBMON_COMPOSE_FILE"]
    service = os.environ.get("ELASTIO_DBMON_COMPOSE_SERVICE", "agent")
    config = json.loads(command("docker", "compose", "-f", compose, "config", "--format", "json", env=env))
    if config["services"][service].get("image") != image:
        raise RuntimeError("compose agent image must use ${ELASTIO_DBMON_AGENT_IMAGE}")
    command("docker", "compose", "-f", compose, "up", "-d", "--no-deps", service, env=env)
    # Refuse a compose file that ignored the image variable.
    container = command("docker", "compose", "-f", compose, "ps", "-q", service, env=env).strip()
    configured = json.loads(command("docker", "inspect", container))[0]["Config"]["Image"]
    if configured != image:
        raise RuntimeError("compose agent image must use ${ELASTIO_DBMON_AGENT_IMAGE}")


def restart_vm(image):
    binary = pathlib.Path(os.environ.get("ELASTIO_DBMON_BINARY", "/usr/local/bin/elastio-dbmon-agent"))
    service = os.environ.get("ELASTIO_DBMON_SYSTEMD_SERVICE", "elastio-dbmon-agent.service")
    container = command("docker", "create", image).strip()
    staged = binary.with_name(binary.name + ".update")
    backup = binary.with_name(binary.name + ".previous")
    try:
        command("docker", "cp", container + ":/usr/local/bin/elastio-dbmon-agent", str(staged))
        staged.chmod(0o755)
        if not binary.is_file():
            raise RuntimeError("configured agent binary does not exist")
        backup.write_bytes(binary.read_bytes())
        backup.chmod(binary.stat().st_mode)
        os.replace(staged, binary)
        try:
            command("systemctl", "restart", service)
        except Exception:
            os.replace(backup, binary)
            command("systemctl", "restart", service)
            raise
    finally:
        command("docker", "rm", container)
        staged.unlink(missing_ok=True)


def update(job, deployment):
    claimed = False
    version = ""
    try:
        report(job, "checking")
        claimed = True
        report(job, "downloading")
        version, image, path = resolve_latest(deployment)
        # Even if the image was cached, inspect the freshly resolved latest digest.
        if version == job["current_version"]:
            # A check is not a rollout and must not show a replacement completed.
            report(job, "idle", version, f"Already running the latest published version ({path})")
            return
        report(job, "restarting", version, path)
        {"ecs": restart_ecs, "docker": restart_docker, "vm": restart_vm}[deployment](image)
        report(job, "verifying", version, path)
    except Exception as error:
        if claimed:
            try:
                report(job, "failed", version, str(error)[:1024])
            except Exception:
                pass
        print("Update did not complete; inspect updater and deployment status", flush=True)


def main():
    deployment = os.environ["ELASTIO_DBMON_DEPLOYMENT"]
    if deployment not in ("ecs", "docker", "vm"):
        raise RuntimeError("unsupported deployment")
    while True:
        try:
            job = api("/update/work?deployment=" + deployment + "&channel=" + os.environ.get("ELASTIO_DBMON_UPDATE_CHANNEL", "production"))
            if job["status"] == "queued":
                update(job, deployment)
        except Exception:
            print("Updater cannot reach Elastio; retrying", flush=True)
        time.sleep(5)


if __name__ == "__main__":
    main()
